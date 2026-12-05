# FCN v4 実導入の手順と復旧手順（F4R7）

この文書は、本番へ段階的に導入するための準備です。
**本番への反映、`main` へのマージ、サービスの停止を伴う操作は、明示的な承認を得てから行います。**

用語: **実測**＝テストベッドで測定、**推定**＝計算や仕様からの見積もり、**未検証**＝測定していない。

## 1. 構成

```
Java 版クライアント ─TCP 25565 (暗号化)→ ConoHa VPS
   Velocity (online-mode=true, modern forwarding)
     └→ fcn-gateway (127.0.0.1:25587)
          ══ WireGuard wg0 ══>  自宅 fcn-origin (WireGuard アドレス:7700)
                                   └→ Paper 1.21.11 (127.0.0.1 のみで待ち受け, online-mode=false,
                                                      proxies.velocity.enabled=true)
統合版: 現在は UDP 19132 → 自宅の Geyser-Spigot（FCN を通らない）。移設は別途承認（R8V3 第 5 節）。
```

## 2. 本番用の設定（案）

### VPS: fcn-gateway

```yaml
gateway:
  listen: "127.0.0.1:25587"          # Velocity だけが接続する。公開しない
  origin_addr: "<自宅の WireGuard アドレス>:7700"
  mode: "v4"
  cache_bytes: 33554432              # 32 MiB/方向（RAM 512 MB 級 VPS 向け。下の第 5 節）
  compress_level: 7
  framing: "auto"
  min_chunk: 128
  cache_resume: true
  auth_key_file: "/etc/fcn/auth_key" # 16 文字以上。Git・ログに残さない。権限 600
```

### 自宅: fcn-origin

```yaml
origin:
  listen: "<自宅の WireGuard アドレス>:7700"  # WireGuard のアドレスだけで待ち受ける
  target_addr: "127.0.0.1:<Paper のポート>"
  cache_bytes: 33554432
  compress_level: 7
  framing: "auto"
  cache_resume: true
  auth_key_file: "/etc/fcn/auth_key"           # gateway と同じ内容
  disable_v2: true
  disable_v3: true
```

- F4R7 から、gateway に鍵があるのに origin が認証を要求しない場合、gateway は接続を拒否します（設定の誤りか、別の origin につながったとみなすため）。
  **鍵は両側にそろえてください。**
- origin は、ハンドシェイク途中の接続を同時に 64 本まで受け付けます。それを超えた接続はすぐ閉じます。
  ハンドシェイクは 10 秒でタイムアウトします（v2 も含む）。

### Velocity と Paper

R8V3_REPORT.md 第 5 節と DEPLOYMENT_A9R5.md に従います。要点は次の 3 つです。
1. `velocity.toml`: `online-mode = true`、`player-info-forwarding-mode = "modern"`、`forwarding-secret-file` を設定し、backend に fcn-gateway を指定する。
2. `paper-global.yml`: `proxies.velocity.enabled: true`、`online-mode: true`、secret は Velocity と同じにする。`server.properties`: `online-mode=false`。
3. チャンク送信の上限 `chunk-loading-basic.player-max-chunk-send-rate` は、性能試験の結果で決めます（第 6 節）。

## 3. 段階的な導入

| 段階 | 内容 | 戻し方 |
|---|---|---|
| 0 | バックアップ（第 7 節）。現状の設定と portctl の状態を記録する | — |
| 1 | 自宅で fcn-origin を起動する（Paper は変更しない）。VPS で fcn-gateway を起動し、トンネルが確立することをログで確認する（`fcn4 tunnel up`） | プロセスを止めるだけ（Paper に影響なし） |
| 2 | VPS に Velocity を置き、backend を fcn-gateway にする。**テスト用ポート**で、管理者の本物のアカウントでログインを試す | Velocity を止める |
| 3 | Paper を Velocity 用の設定にして再起動する（**停止を伴うため承認が必要**） | 設定を戻して再起動 |
| 4 | 公開ポートを Velocity に向ける（**公開設定の変更のため承認が必要**） | 元の転送に戻す |
| 5 | 1 週間の監視（第 8 節）を経て、チャンク送信の上限などを調整する | — |

## 4. 障害時の動作と復旧

| 事象 | FCN の動作（テストで確認した範囲） | 復旧 |
|---|---|---|
| WireGuard の切断と再接続 | gateway は切断を検知してトンネルを閉じる。1 秒以上たってから、次の接続時に再接続する。両側が同じ状態ならキャッシュを引き継ぐ。**実測（Go テスト）**: 切断を 25 回繰り返し、25 回とも引き継ぎ、ハングもリークもなし | 自動。プレイヤーは再接続が必要（接続中のセッションは切れる） |
| origin 側が切断に気づかない | gateway の新しいトンネルが同じキャッシュを要求すると、origin は古いトンネルを止めて引き継ぐ（最大 3 秒） | 自動 |
| 再接続の途中でハンドシェイクに失敗 | F4R7 から、保持していたキャッシュを失わず、次の試行で使う | 自動 |
| origin に到達できない | 接続中のクライアントは拒否される（Velocity が切断を表示する）。gateway の他の処理は止まらない（F4R7 でロックを修正） | WireGuard と自宅の回線を確認する |
| fcn-gateway の停止 | Velocity から backend に接続できない | systemd などで再起動する。キャッシュは RAM だけなので空から始まる（初回参加と同じ量になる） |
| fcn-origin の停止 | gateway は再接続を試み続ける | 起動すれば自動で再接続する |
| 相手のプロトコル違反 | トンネルを閉じる前に GOAWAY（理由コード 5）を送る。正常終了時はコード 4 | ログの `fcn4 tunnel stopped` と相手のログを確認する |
| キャッシュの不一致 | 参照のたびに CRC-32C を照合する。一致しなければトンネルを止め、空のキャッシュでやり直す。誤ったデータは届かない | 自動 |

**FCN をすぐ迂回する方法（ロールバック）**: Velocity の backend を、fcn-gateway の代わりに WireGuard 経由の Paper に直接向けて再読み込みする（`velocity.toml` の `servers`）。
FCN は通信内容を変えないため、Paper 側の変更は不要です（**推定**。手順の実地確認は**未検証**）。

## 5. RAM 512 MB 級 VPS での使用量

| プロセス | 実測 | 推定（キャッシュ満杯時） |
|---|---|---|
| Velocity 4.3.1 | RSS 190〜200 MiB（Bot 1〜2 体、`-Xmx512M`） | 人数に応じて増える。`-Xmx256M` で足りるかは**未検証** |
| fcn-gateway | RSS 15 MiB（Bot 1 体、キャッシュはほぼ空） | `cache_bytes` 32 MiB × 2 方向＋索引で約 80 MiB。64 MiB なら約 150 MiB |
| Geyser（移設した場合） | 未測定 | 未測定 |

- ConoHa の VPS（RAM 462 MiB）では、Velocity と gateway の合計は、32 MiB 設定で約 300 MiB と推定されます。64 MiB 設定では約 350 MiB です。
  Geyser を移すと足りなくなる可能性があります。
- gateway には `GOMEMLIMIT=200MiB` を設定し、Velocity には `-Xmx` の上限を設けることを勧めます。

## 6. 性能と負荷（実測済みの範囲）

- 削減量（B8X4、直接接続、各 5 回）: 全体 −77.6%、再訪問 −99.1%、再接続 −99.0%、8 人 −98.5%（キャッシュが温まった状態）。
- Velocity 経由（vellight、1 回）: 初回 2.29 MB、再訪問 86 kB、再接続 9.9 kB。
- 1 Mbps でのチャンク送信上限（Velocity 経由、各 3 回）: 75 では最大遅延が約 9.7 秒、10 では 0.04〜0.12 秒（読み込みは 19 秒 → 41 秒）。
- 複数人の安定性: 直接接続で 8 人まで（B8X4、TPS 20 を維持）。**Velocity 経由の複数人は未検証**（空き容量の条件による）。

## 7. バックアップとロールバック

本番での作業前に、次を取得します。**取得は読み取りだけで、本番を止めません。**
1. Paper の `server.properties`、`config/paper-global.yml`、`spigot.yml`、`bukkit.yml`、`plugins/` の設定ファイル。
2. VPS の `portctl list` の結果と、nginx の stream 設定（読み取り）。
3. ワールドのバックアップ（既存の手順に従う。FCN はワールドに触れない）。

ロールバックの順番は、第 3 節の段階を逆にたどります。各段階は 1 つ前の状態にだけ戻します。

## 8. 監視

- fcn-gateway と fcn-origin のログ: `fcn4 tunnel up/down`、`cache_resumed`、`WARN`／`ERROR` の件数。
- SIGUSR1 で統計を出力: `app_in`／`wire_out`（削減率）、`refs`（キャッシュヒット）。
- VPS の RSS と swap。自宅の空きディスク（DEV_SAFETY.md の基準）。
