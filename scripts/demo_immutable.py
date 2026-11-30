"""不可变 ConfigMap + 同名替换演练脚本。

用法: python scripts/demo_immutable.py [--base http://127.0.0.1:8000] [--restart-check]

场景：
1. 把当前 ConfigMap 设为不可变（若尚未不可变）。
2. 普通发版被拒绝（409），当前对象正文不变。
3. 用错误 UID 做同名替换 -> 409，当前对象不变。
4. 用当前 UID + 两个键完整正文同名替换 -> 新 UID、仍不可变、不触发滚动重建；
   原有副本继续接单并读原对象。
5. 目录组停掉一台 -> 补位进程挂当前对象；旧进程仍读原对象（新旧挂载并存）；
   试发请求带回实际挂载 UID 和读到的正文。
6. 用旧 UID 再次替换 -> 409，当前对象不变。
"""
import argparse
import asyncio
import json
import sys

import httpx

FAILURES = []


def check(cond: bool, label: str, detail: str = "") -> None:
    print(("  PASS " if cond else "  FAIL ") + label + (f"  [{detail}]" if detail else ""))
    if not cond:
        FAILURES.append(label)


async def get(c, base, path):
    r = await c.get(f"{base}{path}")
    r.raise_for_status()
    return r.json()


async def post(c, base, path, body=None):
    return await c.post(f"{base}{path}", json=body)


async def members(c, base, group):
    return (await get(c, base, "/groups"))["groups"][group]["members"]


async def live(c, base, group):
    return [m for m in await members(c, base, group) if m["state"] != "terminating"]


async def wait_ready(c, base, timeout=30.0):
    for _ in range(int(timeout * 2)):
        g = await get(c, base, "/groups")
        if all(v["ready"] == v["desired"] and v["status"] == "current"
               for v in g["groups"].values()):
            return g
        await asyncio.sleep(0.5)
    raise TimeoutError("groups not ready in time")


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--restart-check", action="store_true",
                    help="只做重启后的持久化核对（控制器需已重启）")
    args = ap.parse_args()

    async with httpx.AsyncClient(timeout=20) as c:
        await wait_ready(c, args.base, 40)

        if args.restart_check:
            print("\n=== 重启后核对：UID / 正文 / 不可变状态 ===")
            cm = await get(c, args.base, "/configmap")
            met = await get(c, args.base, "/configmap/metrics")
            check(bool(cm["uid"]), "重启后仍可查到当前对象 UID", cm["uid"])
            check(cm["keys"].get("greeting.txt") is not None
                  and cm["keys"].get("features.txt") is not None,
                  "重启后仍可查到两个键的正文", json.dumps(cm["keys"], ensure_ascii=False))
            check(cm["immutable"] is True and met["ordinary_publish_code"] == 409,
                  "重启后仍为不可变，普通发版仍被拒绝")
            return

        print("\n=== 1. 设为不可变 ===")
        cm = await get(c, args.base, "/configmap")
        if not cm["immutable"]:
            r = await post(c, args.base, "/configmap/immutable", {"immutable": True})
            check(r.status_code == 200, "当前 ConfigMap 已设为不可变")
        else:
            print("  （已是不可变，跳过）")
        cm = await get(c, args.base, "/configmap")
        old_uid = cm["uid"]
        check(cm["immutable"] is True, "当前对象 immutable=true", old_uid)

        print("\n=== 2. 普通发版被拒绝 ===")
        r = await post(c, args.base, "/configmap/publish",
                       {"changes": {"greeting.txt": "should-not-apply"}})
        check(r.status_code == 409, "普通发版返回 409 Conflict")
        cm2 = await get(c, args.base, "/configmap")
        check(cm2["uid"] == old_uid
              and cm2["keys"]["greeting.txt"] != "should-not-apply",
              "拒绝后当前对象 UID 与正文均未改变")

        print("\n=== 3. 错误 UID 的同名替换被拒 ===")
        new_texts = {"greeting.txt": f"hello immutable {cm2['generation'] + 1}",
                     "features.txt": f"feature=on immutable {cm2['generation'] + 1}"}
        r = await post(c, args.base, "/configmap/replace",
                       {"current_uid": "00000000-0000-0000-0000-000000000000",
                        "data": new_texts})
        check(r.status_code == 409, "UID 不符返回 409")
        check((await get(c, args.base, "/configmap"))["uid"] == old_uid,
              "冲突后当前对象保持原 UID")

        print("\n=== 4. 用当前 UID 同名替换 ===")
        before = {g: {m["id"] for m in await live(c, args.base, g)}
                  for g in ("dir-main", "sub-single", "sub-pair")}
        before_pids = {m["id"]: m["pid"] for g in before
                       for m in await live(c, args.base, g)}
        r = await post(c, args.base, "/configmap/replace",
                       {"current_uid": old_uid, "data": new_texts})
        check(r.status_code == 200, "同名替换成功")
        rep = r.json()
        new_uid = rep["uid"]
        check(new_uid != old_uid, "新对象获得新 UID", f"{old_uid[:8]} -> {new_uid[:8]}")
        check(rep["immutable"] is True, "新对象仍为不可变")
        check(rep["triggered"] == [], "同名替换不触发滚动重建")

        await asyncio.sleep(2)
        after_ids = {g: {m["id"] for m in await live(c, args.base, g)} for g in before}
        after_pids = {m["id"]: m["pid"] for g in after_ids
                      for m in await live(c, args.base, g)}
        check(after_ids == before, "替换后各组副本集合未变（无滚动重建）")
        check(after_pids == before_pids, "替换后各组副本 PID 未变（原进程继续接单）")
        for g in before:
            r = await post(c, args.base, f"/groups/{g}/call")
            body = r.json()
            check(body["served_by"]["mounted_uid"] == old_uid,
                  f"{g} 原副本仍挂原对象", body["served_by"]["mounted_uid"][:8])

        print("\n=== 5. 目录组停一台 -> 补位挂当前对象（新旧并存） ===")
        dir_members = await live(c, args.base, "dir-main")
        check(len(dir_members) == 2, "目录组预置两台", str([m["id"] for m in dir_members]))
        victim, survivor = dir_members[0], dir_members[1]
        r = await post(c, args.base, f"/groups/dir-main/members/{victim['id']}/kill")
        check(r.status_code == 200, f"停掉 {victim['id']}")
        replaced = None
        for _ in range(60):
            live_now = await live(c, args.base, "dir-main")
            newbies = [m for m in live_now
                       if m["id"] not in (victim["id"], survivor["id"])
                       and m["state"] == "ready"]
            if len(live_now) == 2 and newbies:
                replaced = newbies[0]
                break
            await asyncio.sleep(0.5)
        check(replaced is not None, "补位进程已就绪")
        if replaced:
            check(replaced["mounted_uid"] == new_uid,
                  "补位进程挂当前对象", replaced["mounted_uid"][:8])
            old_r = (await post(c, args.base,
                                f"/groups/dir-main/call?member={survivor['id']}")).json()
            new_r = (await post(c, args.base,
                                f"/groups/dir-main/call?member={replaced['id']}")).json()
            print("  旧进程试发:", json.dumps({
                "id": old_r["served_by"]["id"],
                "mounted_uid": old_r["served_by"]["mounted_uid"],
                "values": old_r["values_read_by_process"]}, ensure_ascii=False))
            print("  补位进程试发:", json.dumps({
                "id": new_r["served_by"]["id"],
                "mounted_uid": new_r["served_by"]["mounted_uid"],
                "values": new_r["values_read_by_process"]}, ensure_ascii=False))
            check(old_r["served_by"]["mounted_uid"] == old_uid
                  and old_r["values_read_by_process"]["greeting.txt"]
                  == cm2["keys"]["greeting.txt"],
                  "旧进程读原对象正文")
            check(new_r["served_by"]["mounted_uid"] == new_uid
                  and new_r["values_read_by_process"]["greeting.txt"]
                  == new_texts["greeting.txt"],
                  "补位进程读当前对象正文")
            check(old_r["values_match_mounted_object"]
                  and new_r["values_match_mounted_object"],
                  "试发结果均标记正文与所挂对象一致")

        print("\n=== 6. 用旧 UID 再次替换 -> 冲突且当前对象不变 ===")
        r = await post(c, args.base, "/configmap/replace",
                       {"current_uid": old_uid,
                        "data": {"greeting.txt": "retry-should-not-apply",
                                 "features.txt": "retry-should-not-apply"}})
        check(r.status_code == 409, "旧 UID 重试返回 409")
        cm3 = await get(c, args.base, "/configmap")
        check(cm3["uid"] == new_uid and cm3["keys"] == new_texts,
              "冲突后当前对象 UID 与正文均未改变")

    print("\n==== 汇总 ====")
    if FAILURES:
        print(f"失败 {len(FAILURES)} 项:")
        for f in dict.fromkeys(FAILURES):
            print("  -", f)
        sys.exit(1)
    print("全部断言通过。")
    print("提示：重启控制器后运行 "
          "`python scripts/demo_immutable.py --restart-check` 核对持久化状态。")


if __name__ == "__main__":
    asyncio.run(main())
