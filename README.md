# PyMonitor-Tech（Workers 版）

PyMonitor 的 Cloudflare Workers 修改版，单文件部署。原版 Flask 项目不受影响。


## 功能
- 军蓝色仪表盘：运行总览、在线率圆环、服务器国家/城市自动识别 + 当地天气（真实数据）
- 监控分组：先创建分组，添加监控时下拉选择，分组可折叠
- 有效状态码：默认 200-399，支持区间、单个码、2xx；正常统一显示 HTTP 200
- 故障事件详情：时间、状态码、恢复时间、持续分钟（D1 记录）
- 电报故障推送：设置里填 Bot Token + Chat ID，故障/恢复推送，带测试消息
- 支持 Web 网络功能：登录后通过 Cloudflare 边缘节点访问网页，链接保真重写
- 公开状态页、搜索（顶部）、字体五档、皮肤六色、数据备份导出/本地文件恢复
- 删除二次确认，防误删

## 部署步骤（Cloudflare 后台）
1. 登录 Cloudflare → Workers 和 Pages → 创建 Worker，命名 `pymonitor-workers`。
2. 把本仓库 `worker.js` 全部内容粘贴到 Worker 编辑器，点 Deploy 部署。
3. 创建 KV 命名空间（如 `pymonitor-monitors`），在 Worker 设置 → 绑定里添加 KV，变量名填 `MONITORS`。
4. 创建 D1 数据库（如 `pymonitor-db`），绑定变量名填 `DB`（故障事件记录用）。
5. Worker 设置 → 变量和机密，添加 `ADMIN_PASSWORD`（管理员密码，设为机密）。
6. Worker 设置 → 触发器，添加 Cron 触发器 `* * * * *`（每分钟检测一次）。
7. （可选）Worker 设置 → 域和路由，添加自定义域，如 `pymonitor.你的域名`。
8. 打开域名，未登录自动进入登录页，输入管理员密码即可管理。

## 部署步骤（Wrangler 命令行）
1. 把 `wrangler.toml` 里的 KV ID、D1 ID 改成你自己的。
2. 运行 `npx wrangler deploy`。
3. 运行 `npx wrangler secret put ADMIN_PASSWORD` 设置管理员密码。

## 说明
- Workers 没有服务器休眠：没人访问时不运行，Cron 每分钟唤醒检测，监控不断。
- 电报推送在面板左下角设置里填写，不用写进代码。
- 数据备份：设置里导出 JSON，恢复可导入本地文件；每天自动 KV 快照。
