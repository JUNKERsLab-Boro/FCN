# A9R5 / N7V4: FCN v4 の本番構成の比較と推奨

実施: 2026-12-05。本番サーバー・VPS・WireGuard は変更していない。測定はすべて1台の Mac 上の隔離環境
（Paper 1.21.11 テストサーバー、mineflayer Bot、Velocity 4.3.1 build #45、回線は自作の帯域制限プロキシで模擬）。
表記: **実測**＝この環境で測った値、**推定**＝実測からの計算や公式資料による値、**未検証**＝確かめていないこと。

## 1. 結論

**推奨: A 案の改良版 ——「VPS 上の Velocity が認証と暗号化を終端し、FCN v4 は平文の Minecraft 通信だけを運ぶ。
Paper の圧縮は残し、チャンク送信を回線に合わせて抑える」。**

- 正規アカウント認証とプレイヤー↔VPS 間の暗号化を保ったまま、FCN v4 の削減が効く唯一の実証済みの方法。
  - 再訪は −96%、再接続は −99.6%（実測、Velocity 経由、各1回）。
  - B 案（Paper の online-mode を維持）では、暗号文のため削減は −0.1%（実測）で、事実上ゼロ。
- FCN v4 のコード変更なしで組める。設定だけで実現できる最短の方法でもある。
- ただし、**新しい地形の初回読み込みは、どの方式でも減らない**（Minecraft がすでに圧縮しているため）。
  **1Mbps で読み込み中に約10秒の遅延が出る問題も、Velocity では解決しない**（実測で同じ）。
  これはチャンク送信の抑制で解く必要がある。Paper の設定を変えた予備試験（n=1）では、最大遅延が 約10秒 → 0.08秒 に下がった。

**「Velocity で暗号化を終端すれば、FCN v4 の大幅削減を、認証と WAN 上の暗号化を維持したまま実現できるか」への答え**:
**部分的に「はい」。**
- 実現できるもの: 同じデータの再送（再訪・再接続・同じ場所に来る複数人・定常プレイ）は −95〜99.6% になる。
  隔離環境で実測し、forwarding・直接接続拒否・未認証拒否も確認した。
- 実現できないもの: 新しい地形の初回転送は ±0% のまま。
- 未検証: 本物の Microsoft アカウントでの認証成功、実 VPS・WireGuard・実 WAN、Geyser を Velocity 側へ移した構成、
  Velocity 経由での 2〜8 人の高負荷試験（ディスク空きが基準未満のため保留）。

## 2. 方式の比較

| | A: Velocity が終端 + FCN（推奨） | B: Paper online-mode 維持 + FCN | C: FCN 自身が認証・暗号化を終端 | D1: Gate（Go 製プロキシ）が終端 + FCN | D2: A + Paper の圧縮オフ |
|---|---|---|---|---|---|
| 正規認証 | Velocity が Mojang に問い合わせ（実績のある実装）。拒否側を**実測** | Paper が問い合わせ（現状と同じ） | 自前実装。誤ると認証回避の穴になる | Gate が問い合わせ（Velocity より実績は少ない）。**未検証** | A と同じ |
| 暗号化される区間 | プレイヤー↔Velocity（AES）、VPS↔自宅（WireGuard） | プレイヤー↔Paper の全区間 | プレイヤー↔FCN gateway、VPS↔自宅（WireGuard） | A と同じ | A と同じ |
| 復号される場所 | VPS（Velocity のメモリ）。VPS 内と自宅の 127.0.0.1 は平文 | Paper だけ | VPS（FCN gateway） | VPS | A と同じ |
| 自宅→VPS 送信量: 初回参加 | 2.29 MB（**実測**、RAW と同じ） | 2.30 MB（**実測**、暗号化リプレイで −0.1%） | A と同等（**推定**） | A と同等（**推定**） | 2.39 MB（**実測**、+4%） |
| 再訪 / 再接続 | 86 kB / 9.9 kB（**実測**） | 削減なし（2.3 MB）（**推定**、暗号化リプレイの結果から） | A と同等（**推定**） | A と同等（**推定**） | 26 kB / 12 kB（**実測**） |
| 1Mbps、読み込み中のチャット遅延（最大） | 9.6 秒（**実測**） | RAW と同じ約10秒（**実測**、B8X4） | 抑制を実装すれば改善（**推定**） | 同左 | 9.8 秒（**実測**） |
| 1Mbps、再接続の所要時間 | 6.6 秒（**実測**） | 18.6 秒（**実測**、RAW 相当） | — | — | 6.7 秒（**実測**） |
| 2〜8人 | Velocity なしの v4 で 8人 211 kB（キャッシュが温まった状態）（**実測**、B8X4）。Velocity 経由は**未測定** | RAW 相当 14.2 MB（**実測**） | — | — | — |
| チャンク送信キューの制御 | Paper の設定（静的）。FCN 側の制御は今後の実装 | 同じ（Paper の設定のみ有効） | プロキシ内で直接制御できる（**推定**） | Go なら FCN と同居して制御可能（**推定**） | A と同じ |
| VPS の RAM / CPU | Velocity 190〜200 MiB、約0.25 CPU秒/MB。gateway 15〜53 MiB + キャッシュ最大 64 MiB（**実測**、ローカル） | gateway のみ | gateway のみ（Velocity 分が不要） | Gate は約10 MB という公表値（**未検証**） | Velocity が圧縮も担当（CPU 増） |
| 実装難易度・保守 | 設定のみ。Velocity は公式の modern forwarding | 変更なし | **非常に高い**（ログイン・設定フェーズ、RSA/AES、セッション認証、チャット署名鍵、転送、バージョンごとの変更） | 中（プロキシ交換）〜高（FCN を組み込む場合） | 設定のみ |
| Geyser/Floodgate | Geyser と Floodgate を Velocity 側へ移し、key.pem をバックエンドへ（公式手順）。**未検証** | 現状のまま | 自前で対応が必要 | Gate の対応状況は**未検証** | A と同じ |
| 判定 | **推奨（短期）** | 削減ゼロのため不採用。ただし抑制だけは有効 | 不採用（リスク・保守コストが利益を上回る） | **長期の候補** | 不採用（効果なし、CPU 増） |

B 案について: 暗号化を解かずに FCN が安全にできることは、送信量の削減ではなく**送信の抑制**だけ。
AES-CFB8 はログインごとに鍵が変わり、同じ平文から同じ暗号文が生まれないため、キャッシュは原理的に当たらない。
暗号化リプレイでは 3 回繰り返しても参照は0だった（**実測**）。

C 案について: FCN gateway に Velocity と同じ処理（Mojang セッション認証、暗号化、modern forwarding の発行）を実装すると、
信頼の構造は A と同じになり、得られる利益は JVM 1つ分の RAM（約200 MiB）と、VPS 内の 1 ホップ（約1 ms）だけ。
Minecraft の更新ごとにログイン手順が変わる部分を自前で保守することになり、認証の欠陥は本番の乗っ取りに直結する。
**自前実装はしない**。やるなら、実績のあるプロキシ（Gate）に FCN を組み込む形にする（D1、長期）。

## 3. N7V4 の実測（隔離環境、軽量試験、各条件1回）

| | Velocity なし RAW | Velocity なし v4 | Velocity + RAW | Velocity + v3 | **Velocity + v4** | Velocity + v4（Paper 圧縮オフ） |
|---|---|---|---|---|---|---|
| A1 初回参加（描画距離8） | 2.30 MB / 6.8 秒 | 2.30 MB / 6.8 秒 | 2.30 MB / 6.9 秒 | 2.30 MB / 6.7 秒 | **2.29 MB / 6.8 秒** | 2.39 MB（Paper の出力 14.2 MB）/ 7.1 秒 |
| A2 新規エリア | 2.83 MB | 2.82 MB | 2.83 MB | 2.83 MB | **2.82 MB** | 2.95 MB |
| A3 再訪（キャッシュヒット率） | 2.26 MB | 54 kB（97.6%） | 2.27 MB | 2.07 MB（8.8%） | **86 kB（96.2%）** | 26 kB（99.6%） |
| A4 再接続 | 2.30 MB | 4.5 kB（99.9%） | 2.30 MB | 2.01 MB（12.8%） | **9.9 kB（99.6%）** | 12 kB（100%） |
| 待機時のチャット RTT p50 / p95 / 最大 | 2.0 / 4.5 / 13 ms | 2.5 / 4.0 / 7 ms | 3.0 / 5.5 / 25 ms | 4.0 / 5.0 / 14 ms | **3.0 / 5.0 / 5 ms** | 3.0 / 5.0 / 21 ms |
| `/give` の反映 p50 / p95 | 2.0 / 5.0 ms | 3.0 / 5.1 ms | 3.5 / 9.6 ms | 4.0 / 22 ms | **4.0 / 7.1 ms** | 4.5 / 7.2 ms |
| 2人×3回ログインでの本人確認 | — | — | — | 正しい | **正しい** | 正しい |
| 1Mbps: 参加して読み込み / 読み込み中の最大遅延 | — | — | 18.8 秒 / 9.6 秒 | 19.0 秒 / 9.7 秒 | **18.9 秒 / 9.6 秒** | 19.6 秒 / 9.8 秒 |
| 1Mbps: 再接続 | — | — | 18.6 秒 / 2.30 MB | 16.7 秒 / 2.05 MB | **6.6 秒 / 12 kB** | 6.7 秒 / 18 kB |
| 1Mbps: キューの最大（観測できた分、probe 1回） | — | — | 0.89 MiB | 0.97 MiB | **0.96 MiB** | 1.32 MiB |
| CPU 秒（1回分）: Velocity / gateway / origin | — | — / 0.15 / 0.16 | 2.49 / — / — | 3.27 / 0.18 / 0.26 | **2.88 / 0.17 / 0.17** | 3.29 / 0.54 / 1.03 |
| 最大 RSS: Velocity / gateway / origin | — | — / 15 / 15 MiB | 193 MiB | 200 / 23 / 21 MiB | **191 / 15 / 16 MiB** | 194 / 53 / 43 MiB |

- Velocity が増やす遅延は、ループバック上で約 +0.5〜1 ms（チャットの p50）。
- Velocity 経由でも、1Mbps 時のキューの位置と量は Velocity なし（B8X4）と同じ。
  - Paper のソケット: 約0.2 MB
  - origin の受信バッファ（FCN のバックプレッシャー）: 約0.64 MB
  - FCN 内部: 約0.4 MB
- 測定は Bot のアカウントがないため、オフラインモードの Velocity で行った。
  - Velocity→Paper 側（FCN が運ぶ区間）は、オンラインモードでも同じ形式の平文になる。
  - プレイヤー↔Velocity の暗号化処理にかかる CPU は**未測定**。
- 誤り: 初回の実行では、ベンチの既定モード設定の誤りで Velocity 経由の測定が始まる前に止まった。
  修正後に全体を再実行した（初回実行の結果はリポジトリに含めていない）。

### 暗号化の確認（velcrypt、プレイヤー↔Velocity 間の通信を記録）

| | 最初のサーバーパケット | クライアントの応答 | 記録内に平文で見えたもの |
|---|---|---|---|
| オンラインモード Velocity | 0x01 Encryption Request（172 B） | 0x01 Encryption Response（261 B） | プレイヤー名のみ（暗号化前の Login Start。Minecraft の仕様）。クライアントが受け取ったキック文は**記録に平文で現れない** |
| オフラインモード Velocity（ベンチ用） | 0x03 Set Compression | — | チャット本文も平文 |

### セキュリティ検証（velauth）
次の4つはすべて拒否された（**実測**）:
- Paper への直接接続
- Velocity を迂回した FCN gateway への接続
- 誤った forwarding secret を持つプロキシ経由の接続
- オンラインモード Velocity への未認証クライアントの接続

Velocity 経由の正規の接続は成功した。

### キャッシュの安全性
- **仕組み（コードで確認）**:
  - 送信側は、参照を送る前にキャッシュ内容と全バイトを比較する（`bytes.Equal`）。
  - 受信側は、参照ごとに CRC-32C を検査し、不一致ならトンネルを失敗させる。
  - したがって参照が表すのは「このトンネルですでに送った、全く同じバイト列」だけで、出力は Paper が送ったバイトと常に一致する。
  - 別のプレイヤー向けのデータを参照することはあるが、それは Paper がそのプレイヤーにも同じバイトを送った場合（同じチャンクなど）に限る。
- **実測**: 2人×3回のログインで、Paper が受け取った UUID はすべて本人のものだった。forwarding の MAC 検証も全回成功した。
  上り方向（Velocity→Paper、forwarding データを含む）のキャッシュ挿入は 0 件だった。
- **残るリスク（推定）**: オンラインモードではスキン署名付きのプロフィールが forwarding に含まれ、128 B を超える。
  そのため、上り方向でキャッシュされる可能性がある。キャッシュは RAM のみで、同じバイト列の再送にしか使われないが、
  認証関連データをメモリに残さないよう、ログイン中の上り方向はキャッシュしない設定を追加するのが望ましい（小さな実装）。

## 4. 推奨構成の詳細

```
                     インターネット（WAN）
 Java プレイヤー ──── Minecraft 標準暗号化（AES）、Mojang 認証 ────┐
 統合版プレイヤー ──── Bedrock 暗号化（UDP）───────────────────────┤
                                                                  ▼
 ┌──────────────────────── VPS（信頼境界 1: 平文を扱う） ────────────────────────┐
 │ Velocity（Java 25+、公開 TCP。認証・暗号化終端。bStats オフ）                 │
 │   + Geyser / Floodgate（統合版の変換。Floodgate の key.pem を保持）             │
 │        │ 平文の Minecraft 通信 + modern forwarding（MAC 付き）                  │
 │        ▼ 127.0.0.1                                                              │
 │ fcn-gateway（127.0.0.1 のみで待ち受け、auth_key_file）                         │
 └────────┼────────────────────────────────────────────────────────────────────────┘
          ║ FCN v4 トンネル（WireGuard 内、WAN 上は暗号化）
 ┌────────┼──────────────────────── 自宅（信頼境界 2） ─────────────────────────────┐
 │ fcn-origin（WireGuard のアドレスのみで待ち受け、auth_key_file）                │
 │        ▼ 127.0.0.1                                                              │
 │ Paper（server-ip 127.0.0.1、online-mode=false、proxies.velocity.enabled=true、  │
 │        secret、network-compression-threshold は現状のまま、                     │
 │        player-max-chunk-send-rate を回線に合わせて設定）                        │
 └──────────────────────────────────────────────────────────────────────────────────┘
```

**信頼境界**
- VPS: プレイヤーとの暗号化を終端するため、VPS が侵害されると平文と forwarding secret が漏れる。
  これはどのプロキシ方式でも同じで、現在の構成（VPS は暗号文を転送するだけ）より VPS の重要度は上がる。
  SSH は WireGuard 経由のみ、公開は Velocity の TCP と Geyser の UDP だけ、Web コンソールを緊急時の復旧経路にする（設計のみ。今回は変更していない）。
- 自宅: Paper は 127.0.0.1 だけで待ち受け、origin は WireGuard だけで待ち受ける。
  さらに forwarding の MAC と FCN の認証キーで多重に守る。Paper の `online-mode=false` は、この隔離が前提。
- 秘密情報: forwarding secret（Velocity と Paper）、FCN の認証キー（gateway と origin）、Floodgate の key.pem（プロキシとバックエンド）。
  いずれもファイル権限 600 で保管し、Git に入れない。

**期待性能**（実測からの推定、実 WAN は未測定）
- 自宅→VPS: 定常プレイ（4人）は約0.18 Mbps。再訪・再接続・同じ場所の追加プレイヤーは数十 kB。
  新しい地形 1 エリア（描画距離8）は約2.3〜2.8 MB。
- 1Mbps: チャンク送信を抑えれば、読み込み中も操作の遅延は1秒未満（n=1 の予備結果）。
  抑えない場合は約10秒になる（実測）。
- VPS: Velocity 約200 MiB と gateway（キャッシュ込みで約100 MiB 以下）。Geyser を置く場合はその分が増える（**未測定**）。

**欠点**
- VPS で平文を扱う（上記）。
- Paper の `online-mode=false` を隔離に頼って運用する。
- Velocity には Java 25+ が必要。
- 部品が増える（Velocity、Geyser の移設）。
- 新しい地形の初回転送は減らない。
- キャッシュの効果はトンネルが続いている間に限られる（再接続後の継続は RAM 上の cache_resume のみ）。

**必要な実装**（FCN 側）
1. 必須ではないが推奨: ログイン中の上り方向をキャッシュしない設定。
2. 1Mbps 対策の本命: origin が回線の実効帯域を推定し、Paper からの読み取りとストリームウィンドウを帯域×目標遅延に合わせる。
   Paper 側の `player-max-chunk-send-rate` と組み合わせて検証する。
3. 暗号文を検出したら素通しにする（B 案の構成や移行期間の無駄を省く）。

**導入手順**（いずれも本番は承認後）
1. 隔離リハーサル: 本物のアカウント（利用者本人）で、オンラインモード Velocity→FCN→テスト Paper に参加できるか確認する。
2. 隔離環境で Geyser/Floodgate を Velocity に載せ、統合版の参加とスキン表示を確認する。
3. 同じく隔離環境で、Velocity 経由の 2〜8 人の高負荷試験と、`player-max-chunk-send-rate` の調整試験を行う（空き 15 GiB 以上が条件）。
4. VPS: Java 25+、Velocity、fcn-gateway（127.0.0.1）を導入する。公開ポートを Velocity TCP と Geyser UDP に限定する
   （現在の portctl は UDP 19132 だけを扱うため、TCP の公開は別途の VPS 作業になる）。
5. 自宅: fcn-origin を WireGuard のアドレスで待ち受けさせる。Paper は 127.0.0.1、`online-mode=false`、`proxies.velocity`、
   チャンク送信速度を設定する。本番ワールドのバックアップ後に行う。
6. 切り戻し: 現在の直接公開（online-mode=true）の設定を保存しておき、問題があれば戻す。

## 5. 最短の実用化と、長期の最高性能

| | 最短で実用化 | 長期で性能を追求 |
|---|---|---|
| 構成 | A: Velocity（VPS）+ 現在の FCN v4 + Paper のチャンク送信速度を静的に調整 | D1: Go 製プロキシ（Gate など）に FCN gateway を組み込んだ単一プロセス + 帯域適応型の抑制 |
| FCN の変更 | なし（推奨: ログイン中の上りをキャッシュしない設定） | 大: プロキシと FCN の統合、プレイヤーごとの公平な送信スケジュール、チャンクバッチ応答を使った送信制御 |
| 期待効果 | 再送 −95〜99.6%（実測）、遅延は静的設定で改善（予備結果） | VPS の RAM 削減（Velocity 約200 MiB が不要、推定）、1 ホップ減、回線変動への自動追従（推定） |
| リスク | 低〜中（実績のある部品） | 高（プロキシの保守、認証を自前で扱う範囲が増える） |

## 6. 未検証事項
- 本物の Microsoft アカウントでの認証成功（拒否側のみ確認済み）
- 実 VPS、WireGuard、実 WAN（遅延・ロス）での送信量と遅延
- Velocity 経由での 2〜8 人の高負荷試験と、反復測定（今回は各1回。ディスク空き 12.7 GiB で、基準の 15 GiB 未満）
- Geyser/Floodgate を Velocity に移した構成、統合版の挙動、Geyser の VPS 負荷
- プレイヤー↔Velocity の暗号化処理にかかる VPS の CPU
- Gate の 1.21.11 対応、RAM、forwarding（公表値のみ）
- 1人の読み込みが他のプレイヤーの操作を遅らせる度合い

出典: [Velocity: player information forwarding](https://docs.papermc.io/velocity/player-information-forwarding)、
[Velocity: securing your servers](https://docs.papermc.io/velocity/security)、
[Velocity: tuning](https://docs.papermc.io/velocity/tuning/)、
[Velocity downloads](https://papermc.io/downloads/velocity)、
[Floodgate proxy setup](https://geysermc.org/wiki/floodgate/setup/proxy-servers)、
[Gate: why Gate](https://www.mintlify.com/minekube/gate/why-gate)、
[Gate: forwarding modes](https://www.mintlify.com/minekube/gate/security/forwarding-modes)。
