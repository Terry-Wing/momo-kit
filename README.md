# MOMO-Kit

MOMO 配套一体化工具箱（单容器 Web 控制台），集成 **LTX 洗版**、**Telegram 群组 CSV 实时监控导入** 与 **可选自动整理**。

## 核心功能

- **LTX 洗版**
  - **Emby 媒体库洗版**：联动 MOMO 检索 Emby 库内已存在但缺少 `LTX破解` 的影片，同时支持 **LTX 板块** 与 **1080 高清破解板块** 双源比对与择优；支持一键同步 Emby、推送 CD2 并自动移走旧版目录至回收站。
  - **订阅目录洗版**：扫描指定订阅下载目录（自动过滤小体积广告视频和已有 LTX 文件），与 MOMO（LTX + 1080 高清破解）比对，自动识别 Emby 库内已有 LTX 的重复项并支持批量「仅删旧版」或「推送 LTX 并删旧」。
- **Telegram 群组 CSV 实时监控**
  - 内置 Web 扫码登录（支持 2FA 两步验证），无需额外配置 `tun2socks`，直接通过 SOCKS5 / HTTP 代理连接 Telegram。
  - 支持无限自动重连、60 秒断线检测、5 分钟心跳保活，以及重启/断线重连后自动补扫最近消息，彻底防漏导。
  - 支持按群组 ID、发送人用户名/ID、文件名正则（如 `(ltx|x1080x).*\.csv$`）精准过滤，自动上传导入 MOMO、群内回复及联动 MOMO 机器人发送导入通知。
- **自动整理（默认关闭，按需开启）**
  - 可选 LTX 目录自动追加 `-LTX` 后缀并清理广告小文件。
  - 可选刮削后按 NFO 关键词自定义 4 路分流。

## 快速部署

1. 克隆仓库并进入目录：
   ```bash
   git clone https://github.com/Terry-Wing/momo-kit.git
   cd momo-kit
   ```
2. 编辑 `docker-compose.yml`：
   - 将 `/path/to/CloudNas` 修改为你宿主机上 CloudDrive2 的实际挂载根目录（**保留 `:rslave`**）；
   - 将环境变量 `HOST_CLOUDNAS_PREFIX` 同步改为相同的宿主机路径。
3. 构建并启动：
   ```bash
   docker compose up -d --build
   ```
4. 浏览器打开 `http://你的NAS_IP:8025` 进入 Web 控制台。

## 首次使用配置

1. **系统设置**：填写你的 MOMO 地址、管理员账号密码并测试连接；如需使用 Telegram CSV 监控，填写自己的 `API ID`、`API Hash`（可在 [my.telegram.org](https://my.telegram.org) 申请）及代理地址。
2. **CSV 监控**：点击生成二维码，使用手机 Telegram 扫码登录，从群组列表中勾选目标群组并保存。
3. **LTX 洗版**：选择旧版影片回收目录 / 订阅扫描目录后即可使用。
