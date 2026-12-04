# FCN プロトコル v4 仕様

この文書は、FCN v4 のワイヤ形式と、両端が守るべき規則を定めます。設計の理由と実測は [ARCHITECTURE_V4.md](ARCHITECTURE_V4.md) にあります。実装は [internal/v4](internal/v4) です。

v4 は v3（[PROTOCOL_V3.md](PROTOCOL_V3.md)）を土台にしています。ストリーム、フロー制御、生存確認、ミラーキャッシュの基本操作は v3 と同じです。v3 と**互換性はありません**。マジック `"FCN4"` で区別し、オリジンは同じポートで v2・v3・v4 を受け付けます。

## 1. v3 からの変更点（要約）

| 項目 | v3 | v4 |
|---|---|---|
| マジック / version | `"FCN3"` / 3 | `"FCN4"` / 4 |
| ハンドシェイク | 1 往復（+ 認証証明） | 2 往復（Hello/Reply の後に再開要求/再開応答） |
| キャッシュしないリテラル | なし（すべてのバイトがいずれかのチャンクに属する） | LIT の flags に **nocache**（0x2） |
| 圧縮 | LITZ（リテラル 1 つごとに deflate の sync flush） | **GROUP**（フレームの並びをまとめて 1 回の sync flush）。LITZ は廃止 |
| 空の LIT | 不可 | chunk_end の場合のみ可（早めに送り切ったチャンクの終わりを示す） |
| トンネルをまたぐキャッシュ | なし（トンネルごとに空から） | **再開**。両端の状態が一致すると証明できた場合のみ |
| ミラーの状態要約 | なし | 操作数と digest（§6.3） |

送信側の区切り方（Minecraft のパケット境界で区切る、など）は送信側だけの判断で、ワイヤ形式には現れません（§6.1）。

## 2. 整数の表現

- `uvarint`: 符号なし可変長整数（LEB128）。
- `u32` / `u64`: ビッグエンディアン。

## 3. ハンドシェイク

ゲートウェイがトンネル接続を開いた直後に、次の 4 つのメッセージを順に交換します。全体に 10 秒の期限があります。

### 3.1 メッセージ 1: ゲートウェイ → オリジン（Hello）

```
"FCN4"          4 bytes
version         1 byte  (= 4)
nonce_g         16 bytes (乱数)
params          param_count uvarint, (key uvarint, value uvarint) × param_count
```

### 3.2 メッセージ 2: オリジン → ゲートウェイ（Reply）

```
"FCN4"          4 bytes
status          1 byte  (0 = OK, 1 = バージョン不一致, 2 = パラメータ不正, 3 = 認証が必要)
nonce_o         16 bytes
auth_required   1 byte
status == 0: params
status != 0: msg_len uvarint, msg (UTF-8, 最大 256 B)。オリジンはこの後に接続を閉じる
```

### 3.3 メッセージ 3: ゲートウェイ → オリジン（認証証明 + 再開要求）

```
auth_required == 1 の場合: HMAC-SHA256(key, "fcn4-gateway-proof" || nonce_g || nonce_o)  32 bytes
params（再開要求。保持しているキャッシュがなければ param_count = 0）
```

### 3.4 メッセージ 4: オリジン → ゲートウェイ（再開応答）

```
params: resumed, epoch_hi, epoch_lo
```

オリジンは、認証を確認した**後で**再開するかを決めます。メッセージ 4 の後、両端はフレームを送り始めます。

### 3.5 パラメータ

| key | 名前 | 使う場所 | 意味 |
|---|---|---|---|
| 1 | cache_up | 1, 2 | ゲートウェイ→オリジン方向のミラー容量（Reply は確定値 ≤ 希望値） |
| 2 | cache_down | 1, 2 | オリジン→ゲートウェイ方向のミラー容量 |
| 3 | window | 1, 2 | 送り手が受け入れる、ストリームあたりの受信窓（262,144〜67,108,864） |
| 4 | max_streams | 1, 2 | 同時ストリーム数（Reply は確定値 ≤ 希望値） |
| 5, 6 | epoch_hi, epoch_lo | 3, 4 | キャッシュの世代 ID（128 bit） |
| 7, 8 | up_ops, up_digest | 3 | ゲートウェイ→オリジン方向のミラーの操作数と digest |
| 9, 10 | down_ops, down_digest | 3 | オリジン→ゲートウェイ方向のミラーの操作数と digest |
| 11 | resumed | 4 | 1 = 保持していたミラーで続ける、0 = 両端とも空のミラーから |

未知の key は無視します。

### 3.6 バージョンの検出

- v2 / v3 のオリジンは `"FCN4"` を知らないので接続を閉じます。ゲートウェイは Reply 前の EOF / 接続リセットを `ErrVersion` として報告します。
- v4 のオリジンは先頭 4 バイトで v2・v3・v4 を区別します（`disable_v2`、`disable_v3` で旧版を拒否）。
- マジックが `"FCN4"` で version が 4 以外なら、status 1 を返して閉じます。

## 4. フレーム形式

先頭 1 バイトの上位 4 bit が kind、下位 4 bit が flags（LIT 以外は 0）。

| kind | 名前 | フィールド | 向き |
|---|---|---|---|
| 0x1 | LIT | stream uvarint, len uvarint, bytes[len] | 両方 |
| 0x2 | GROUP | raw_len uvarint, comp_len uvarint, bytes[comp_len] | 両方 |
| 0x3 | REF | stream uvarint, distance uvarint, count uvarint, check u32 | 両方 |
| 0x4 | OPEN | stream uvarint | ゲートウェイ→オリジン |
| 0x5 | FIN | stream uvarint | 両方 |
| 0x6 | RST | stream uvarint, code uvarint | 両方 |
| 0x7 | STOP | stream uvarint, code uvarint | 両方 |
| 0x8 | WINDOW | stream uvarint, increment uvarint | 両方 |
| 0x9 | PING | 8 bytes | 両方 |
| 0xA | PONG | 8 bytes | 両方 |
| 0xB | GOAWAY | code uvarint | 両方 |

LIT の flags（どちらか一方だけ、または 0）:
- `0x1` **chunk_end**: このリテラルでチャンクが完結する。
- `0x2` **nocache**: このリテラルはどのチャンクにも属さない。受信側は届けるだけで、ミラーは変えない。

上限（違反はプロトコル違反）:
- LIT の len: 1〜65,536。ただし flags = chunk_end のときに限り 0 を許す。
- GROUP の raw_len: 1〜131,072、comp_len: 1〜132,096。
- REF の distance ≥ 1、count 1〜4,096。1 チャンクは最大 65,536 バイト。

### 4.1 GROUP

- GROUP の中身（展開後）は、**完結したフレームの並び**です。中のフレームは、GROUP の位置にそのフレームが順に並んでいた場合とまったく同じに処理します。
- 中に入れてよいのは GROUP 以外のすべての kind です。GROUP の入れ子、途中で切れたフレーム、余り（raw_len とずれる）はプロトコル違反です。
- 中のフレームにも §4 の検査をすべて適用します。

## 5. ストリーム

v3 §5 と同じです（ID の割り当て、OPEN、FIN / RST / STOP、解放の条件、エラーコード）。

## 6. キャッシュ

### 6.1 区切りと種類（送信側だけが決める）

送信側は、各ストリームの各方向を**区間**に分けます。区間は次のどちらかです。

- **チャンク**: ミラーに登録する（最大 65,536 バイト）。最後のリテラルに chunk_end を立てる。リピートは REF で送れる。
- **plain**: ミラーに登録しない。リテラルは nocache で送る。

区切り方と種類は送信側の自由で、受信側は flags だけに従います。実装（[split.go](internal/v4/split.go)）は Minecraft のパケット境界を使い、合わない場合は v3 と同じ CDC に戻ります（[ARCHITECTURE_V4.md](ARCHITECTURE_V4.md) §3）。

受信側の規則:
- ストリームごとに open chunk（完結していないチャンクの受信済みバイト）を持つ。
- nocache の LIT が届いたとき、open chunk が空でなければプロトコル違反（チャンクの途中に plain を挟めない）。
- 空の LIT（chunk_end）は、open chunk をそのまま 1 チャンクとして登録する。

### 6.2 ミラーの操作

v3 §6.2 と同じです（register / insert / touch、エントリあたり 96 バイトの加算、ID は 1 から連番、REF の検査と不一致時の GOAWAY code 5）。

| フレーム | 両端の動作 |
|---|---|
| LIT, flags = 0 | バイトを open chunk に追加 |
| LIT, chunk_end | `open chunk + バイト` を register、open chunk を空にする |
| LIT, nocache | 届けるだけ（ミラーは変えない） |
| REF | v3 と同じ（各エントリを touch して届ける） |

### 6.3 状態の要約（操作数と digest）

各ミラーは、insert と touch のたびに次の値を更新します（両端で同じ操作を同じ順に適用するので、同じ値になります）。

```
ops    += 1
x       = kind << 62 ^ id << 32 ^ crc32c(entry)     (kind: touch = 1, insert = 2)
digest  = (digest ^ x) * 0x100000001b3   (mod 2^64)
digest ^= digest >> 29
```

### 6.4 キャッシュの再開

- 新しいミラーを作るとき、オリジンは乱数の **epoch**（128 bit）を決め、メッセージ 4 で伝えます。
- トンネルが終わると、両端はそのミラー（両方向）と epoch を保持してよい（端点ごとに最大 1 組）。
- ゲートウェイは、保持していればメッセージ 3 で epoch と両方向の ops・digest を送ります。
- オリジンは、次のすべてが成り立つときに限り resumed = 1 を返し、保持していたミラーを使います。
  - 認証（設定されている場合）が成功した。
  - epoch が一致し、両方向の ops と digest がオリジン側の値と一致する。
  - 確定したミラー容量（cache_up / cache_down）が、保持していたミラーの容量と一致する。
- それ以外は resumed = 0 で、両端とも空のミラーから始め、保持していたミラーは捨てます。
- 同じ epoch のトンネルがオリジンでまだ生きている場合、それは同じゲートウェイが放棄した古いトンネル（片側だけ切れたリンク）です。オリジンはそれを閉じ、ミラーを回収してから比較します（最大 3 秒）。
- ゲートウェイは resumed = 1 を受け取ったら、自分の保持していたミラーの epoch と容量が一致することを確認します（不一致は接続失敗）。
- deflate の文脈（§6.5）は再開しません。新しいトンネルごとに空から始めます。

切断の瞬間に送信中だったフレームがあると、両端の ops / digest が一致しないため再開しません。誤ったデータを使うことはありません。

### 6.5 圧縮（GROUP）

- 各方向に 1 本の deflate ストリーム（RFC 1951）があります。GROUP の中身だけがこのストリームを通ります。
- 送信側は、中身（フレームの並び）を deflate に書き、sync flush を行い、末尾 4 バイト `00 00 ff ff` を除いて送ります。
- 受信側は payload の後に `00 00 ff ff 01 00 00 ff ff` を付け、**直近 32 KiB の GROUP 展開結果を辞書**にした新しい inflater で、ちょうど raw_len バイトを復号します。
- どのフレームを GROUP に入れるかは送信側の自由です。実装は、制御フレーム、REF、小さいリテラル、圧縮できるリテラルを入れ、Minecraft が圧縮済みのパケット（zlib）などの圧縮できないリテラルは GROUP の外に LIT で送ります。順序を保つため、GROUP の外にフレームを書く前に、それまでに溜めたフレームを GROUP として書き出します。
- 圧縮レベル 0 の送信側は GROUP を使いません。

## 7. フロー制御

v3 §7 と同じです。LIT は len、REF は参照するチャンクの合計長だけクレジットを消費します。GROUP 自体は消費せず、中のフレームが消費します。

## 8. 生存確認とタイムアウト

v3 §8 と同じです（PING 15 秒、無通信 60 秒で切断、書き込み 2 分、TCP keepalive 30 秒、TCP_NODELAY）。

## 9. 異常時の扱い

v3 §9 に加えて、GROUP の入れ子、GROUP 内の途中で切れたフレーム、LIT の不正な flags（chunk_end と nocache の同時指定など）、chunk_end 以外の空の LIT、open chunk がある状態での nocache はプロトコル違反です。

## 10. 将来の拡張

- 未知のハンドシェイクパラメータは無視されるので、任意の機能はパラメータで交渉できます。
- 再開の状態をディスクに保存すれば、プロセスの再起動をまたいで再開できます（形式は変わりません。未実装）。
