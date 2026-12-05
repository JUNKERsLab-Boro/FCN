# 通常の Paper／FCN v4／FCN-S の比較仕様（R8V3）

FCN-S（別リポジトリの Go プロジェクト）は、永続キャッシュ（Phase 1）だけが完成しています。
origin／gateway 間の通信は、まだ実装されていません。
そのため、**FCN-S の通信削減率は現時点では測定できません**。

この文書は、FCN-S が完成したときに、3 方式を同じ条件で比べるための仕様です。
FCN-S 側には、すでに `benchmarks/STAGE_C_PLAN.md` という計画があります。
この文書はその計画と矛盾しないように、FCN 側の基準値と固定条件を定めます。
FCN-S のファイルは変更していません。

## 1. 比較する 3 方式

すべての方式で、同じ Velocity テストプロキシを通します。
modern forwarding を使い、Velocity は 127.0.0.1 で動かします。

| 方式 | 経路 | B8X4 のモード名 |
|---|---|---|
| 通常の Paper | Velocity → 帯域制限 → Paper | `vraw` |
| FCN v4 | Velocity → fcn-gateway → 帯域制限 → fcn-origin → Paper（RAM キャッシュ） | `vv4` |
| FCN-S | Velocity → fcns-gateway（ディスクキャッシュ）→ 帯域制限 → fcns-origin → Paper | 未実装。FCN-S 側のコピーに `vfcns` として追加する |

## 2. 固定する条件

| 項目 | 値 |
|---|---|
| サーバー | Paper 1.21.11、テスト専用、ポート 25610。本番サーバーは使わない |
| ワールド | `b8x4-world`（seed 20261205、事前生成済み）。地点は `b8x4-spots.json` の `spawn`／`area1` |
| 移動経路 | 地点 spawn で参加 → 再ログイン → area1 へテレポート → spawn へ戻る（`scenarioFcnsBase` の F1〜F5） |
| 描画距離 | 8 |
| プレイヤー数 | 1 人（軽量試験）。2／4／8 人は空き容量 15 GiB 以上のときだけ実施 |
| 帯域 | 自宅→VPS 方向を 1 Mbps（125,000 B/s）に制限（`shaper.mjs`） |
| Paper の設定 | 圧縮しきい値 256、`player-max-chunk-send-rate` は既定値 75 |
| 主な指標 | 自宅→VPS の TCP ペイロード（帯域制限プロキシで計測）。クライアント受信量とは混ぜない。TCP/IP と WireGuard のヘッダーは推定値として別に示す |
| 回数 | 各条件 3 回以上。1 回目（キャッシュなし）と 2 回目以降は分けて集計し、中央値・最小・最大を示す |

## 3. 重視する 3 条件と、FCN-S が勝つべき条件

| # | 条件 | 手順（`scenarioFcnsBase`） | FCN v4 の予想 | FCN-S に期待すること |
|---|---|---|---|---|
| 1 | 初回ログイン | F1: 空のキャッシュで参加 | 削減なし（通常の Paper と同じ） | 削減なし。同等であることを確認する |
| 2a | 再ログイン | F2: 退出してすぐ再参加 | 約 99% 削減（B8X4 で実測） | FCN v4 と同等 |
| 2b | 再訪問 | F3a: 新しい地域 → F3b: spawn へ戻る | 約 96〜99% 削減（実測） | FCN v4 と同等 |
| 3a | VPS 側のプロセス再起動後 | F4: gateway だけ再起動して再参加 | **キャッシュが消え、初回と同じになる見込み** | **ここで大幅に削減できれば FCN-S の利点** |
| 3b | 両側の再起動後 | F5: gateway と origin を再起動して再参加 | 初回と同じになる見込み | origin 側が「VPS が持っている鍵」を復元できる場合に限り削減 |

判定方法:
- F4 と F5 の自宅→VPS バイト数を、FCN v4 と FCN-S で比べる。
- 3 回以上の実測値の範囲が重ならない場合に、FCN-S の方が優れていると判定する。
- FCN-S 側の参照の数と、参照したバイト数を併記する。
- チャット・`/give` の往復時間が FCN v4 より悪化していないことも確認する。
- 誤ったデータを一度も送らないことを確認する（`scenarioIntegrity` と、ブロック変更後の再読み込み）。

## 4. FCN v4 側の基準値（実測）

測定には `run.mjs --plan fcnsbase` を使います（空き容量が 10 GiB 以上のとき）。

```sh
scripts/safe-test.sh --class mc -- node testbed/bench/b8x4/run.mjs --plan fcnsbase --reps 3 --rates 125000 --id fcnsbase
node testbed/bench/b8x4/summarize.mjs testbed/results/b8x4/fcnsbase
```

**R8V3 の時点では未実行**です（空き容量が不足したため）。
既存の Velocity 経由の測定（各 1 回）では、初回参加 2.29 MB、再訪問 86 kB、再ログイン 9.9 kB でした。
F4／F5 は未測定です。

## 5. FCN-S 側の残作業（FCN-S プロジェクトで行うこと）

1. fcns-origin／fcns-gateway を作る。Minecraft の状態の追跡、REF／DATA／WANT、HAVE／EVICTED、認証付きプロトコル（DESIGN.md 第 6 節）が必要。
2. 単体テストを用意する。「ブロック変更後に古いデータを送らない」「キャッシュにないものは作らずに取り寄せる」「Login と Configuration 状態はキャッシュしない」の 3 つ。
3. B8X4 テストベッドのコピーに `vfcns` モードを追加する。プロセス再起動（F4／F5）では、FCN-S のキャッシュディレクトリを残す。
4. キャッシュがない場合を試す。F4 の前にキャッシュディレクトリを空にして、通常の転送に戻ることを確認する。
5. 空き容量が 15 GiB 以上のとき、2／4／8 人と 512 kbps の条件を追加する。
