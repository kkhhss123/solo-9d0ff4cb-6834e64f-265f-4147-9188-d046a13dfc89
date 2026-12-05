#!/usr/bin/env node
/* 演练页 DOM 冒烟（需先在环境中安装 jsdom：`npm install jsdom`，
 * 或用 NODE_PATH 指向已安装 jsdom 的 node_modules）。
 *
 * 用法：
 *   node scripts/jsdom_smoke.js http://localhost:8000 [--seed-click]
 *
 * 加载真实页面与 drill/static/app.js，断言：首屏分片卡片/计数口径行渲染、
 * 台账与总量表有行、无页面脚本错误；可选点击“生成示例流量”核对双卡片；
 * 并通过真实表单 submit 上报一条，核对结果框与卡片轮询刷新。
 * 退出码 0 表示全部通过。
 */
"use strict";

const { JSDOM, VirtualConsole } = require("jsdom");

const base = (process.argv[2] || "http://127.0.0.1:8000").replace(/\/$/, "");
const seedClick = process.argv.includes("--seed-click");
const checks = [];
const pageErrors = [];

function check(cond, msg) {
  checks.push(!!cond);
  console.log(`${cond ? "\x1b[32mPASS\x1b[0m" : "\x1b[31mFAIL\x1b[0m"}  ${msg}`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeout = 10000, label = "condition") {
  const deadline = Date.now() + timeout;
  let last;
  while (Date.now() < deadline) {
    try {
      last = fn();
      if (last) return last;
    } catch (e) {
      last = e;
    }
    await sleep(100);
  }
  throw new Error(`等待超时：${label}（last=${last && last.message ? last.message : last}）`);
}

(async () => {
  const htmlResp = await fetch(base + "/");
  if (!htmlResp.ok) throw new Error(`页面 HTTP ${htmlResp.status}`);
  const html = await htmlResp.text();
  const vc = new VirtualConsole();
  vc.on("jsdomError", (e) => pageErrors.push("jsdomError: " + (e.message || e)));
  vc.on("error", (...a) => pageErrors.push("console.error: " + a.map(String).join(" ")));

  const dom = new JSDOM(html, {
    url: base + "/",
    runScripts: "dangerously",
    resources: "usable",
    pretendToBeVisual: true,
    virtualConsole: vc,
    beforeParse(window) {
      window.addEventListener("error", (e) => pageErrors.push("window.error: " + e.message));
      // jsdom 未实现 fetch：用 Node 原生 fetch 桥接相对路径。
      window.fetch = (input, init) => {
        let url = typeof input === "string" ? input : input.url;
        if (url.startsWith("/")) url = window.location.origin + url;
        return globalThis.fetch(url, init);
      };
    },
  });
  const { window } = dom;
  const doc = window.document;

  // 等首屏卡片渲染（初始为 “–”，/api/state 返回后变成 “N 条”或“库文件已移走”）
  await waitFor(() => {
    const t = doc.querySelector("#b-events").textContent;
    return t && (/\d+\s*条/.test(t) || t.includes("移走"));
  }, 10000, "首屏 B 卡片");
  await sleep(2000); // 等 1.5s 状态轮询与 3s 总量/台账轮询各跑一轮

  const modeText = doc.querySelector("#mode-text").textContent;
  const aEvents = doc.querySelector("#a-events").textContent;
  const bEvents = doc.querySelector("#b-events").textContent;
  const aSrc = doc.querySelector("#a-stats-src").textContent;
  const bSrc = doc.querySelector("#b-stats-src").textContent;
  const aSrcCls = doc.querySelector("#a-stats-src").className;
  console.log(`\n[render] mode=${modeText}`);
  console.log(`[render] A events="${aEvents}" src="${aSrc}" class="${aSrcCls}"`);
  console.log(`[render] B events="${bEvents}" bytes="${doc.querySelector("#b-bytes").textContent}" src="${bSrc}"`);

  check(pageErrors.length === 0,
    `页面加载与轮询无脚本错误（errors=${pageErrors.length}: ${pageErrors.slice(0, 3).join(" | ")}）`);
  check(aSrc.includes("计数口径"), "A 卡片渲染计数口径说明行");
  check(bSrc.includes("计数口径"), "B 卡片渲染计数口径说明行");
  check(/\d+\s*条/.test(aEvents) || aEvents.includes("已移走"), "A 卡片事件数已渲染");
  check(/\d+\s*条/.test(bEvents) || bEvents.includes("已移走"), "B 卡片事件数已渲染");
  check(doc.querySelector("#ledger-table tbody tr").children.length > 0, "台账表已渲染行");
  check(doc.querySelector("#totals-table tbody tr").children.length > 0, "总量表已渲染行");

  if (aEvents.includes("库文件已移走")) {
    check(aSrc.includes("旧数已撤下") && aSrcCls.includes("stats-src-absent"),
      "移走态 A 卡片口径行显示“旧数已撤下”且使用 absent 样式");
    check(doc.querySelector("#a-bytes").textContent.includes("已合并"), "移走态 A 字节位显示“—（已合并）”");
    check(modeText.includes("退役已生效"), "顶部徽标显示退役已生效");
  }

  if (seedClick) {
    doc.querySelector("#btn-seed").click();
    await waitFor(() => doc.querySelector("#a-events").textContent.trim() === "3 条"
      && doc.querySelector("#b-events").textContent.trim() === "3 条",
    15000, "种子后 A/B 各 3 条");
    check(doc.querySelector("#a-events").textContent.trim() === "3 条", "点击“生成示例流量”后 A 卡片=3 条");
    check(doc.querySelector("#b-events").textContent.trim() === "3 条", "点击“生成示例流量”后 B 卡片=3 条");
    check(doc.querySelector("#a-stats-src").className.includes("stats-src-initialized"),
      "新卷计数口径样式为 initialized（绿色）");
  }

  // 通过页面表单上报一条（走真实 submit 监听 + api() + 结果渲染）
  const eid = "jsdom-form-" + Date.now();
  doc.querySelector("#report-entry").value = "a";
  doc.querySelector("#report-artifact").value = "jsdom-page-art";
  doc.querySelector("#report-bytes").value = "4242";
  doc.querySelector("#report-event-id").value = eid;
  const form = doc.querySelector("#report-form");
  form.dispatchEvent(new window.Event("submit", { bubbles: true, cancelable: true }));
  await waitFor(() => doc.querySelector("#report-result").textContent.includes("已提交并入账"),
    10000, "上报成功结果");
  check(doc.querySelector("#report-result").textContent.includes(eid), "上报结果框显示本次 event_id");
  check(doc.querySelector("#report-result").textContent.includes("shard_a.db")
    || doc.querySelector("#report-result").textContent.includes("shard_b.db"),
  "上报结果框显示实际物理库");

  // 卡片随 1.5s 轮询刷新；按当前路由观察实际入账卡片（dual+entry=a -> A；
  // retired 后所有入口 -> 保留库 B，移走的 A 保持“已移走”）。
  const beforeA = doc.querySelector("#a-events").textContent.trim();
  const beforeB = doc.querySelector("#b-events").textContent.trim();
  await waitFor(() => {
    const ta = doc.querySelector("#a-events").textContent.trim();
    const tb = doc.querySelector("#b-events").textContent.trim();
    return ta !== beforeA || tb !== beforeB;
  }, 7000, "上报后分片卡片刷新");
  const afterA = doc.querySelector("#a-events").textContent.trim();
  const afterB = doc.querySelector("#b-events").textContent.trim();
  console.log(`[form] A card "${beforeA}" -> "${afterA}"；B card "${beforeB}" -> "${afterB}"`);
  check(afterA !== beforeA || afterB !== beforeB,
    `表单上报后分片卡片自动刷新（A: ${beforeA}→${afterA}；B: ${beforeB}→${afterB}）`);

  await sleep(500);
  check(pageErrors.length === 0,
    `整个交互过程无页面脚本错误（errors=${pageErrors.slice(0, 3).join(" | ")}）`);

  const failed = checks.filter((x) => !x).length;
  console.log(`\njsdom 冒烟汇总：通过 ${checks.length - failed}/${checks.length}，页面错误 ${pageErrors.length}`);
  dom.window.close();
  process.exit(failed ? 1 : 0);
})().catch((e) => {
  console.error("JSDOM HARNESS ERROR:", e);
  process.exit(2);
});
