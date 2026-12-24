# エージェント運用フロー

closing-alpha をエージェント（Yaccho）との対話で進めるための運用フロー。
Qiita 記事「AIエージェントに『テスト→SSHデプロイ→GitHub記録』まで任せる運用スキームを作った」
（https://qiita.com/oozunzun/items/146795ef2597e9138a5e）のスキームを、
このプロジェクト向けに翻案したもの。2026-12-15 にれおが承認。

## 役割分担

| 担当 | 役割 |
| --- | --- |
| れお（人間） | 方針の決定、修正範囲の承認、サービス側の本人操作（Oracle サインアップ、カード情報、IB Key 承認）、実機・実環境での確認、PR のレビューとマージ |
| Yaccho（エージェント） | 実装、テスト、精査、デプロイの実行、GitHub への記録、運用ルールのファイル化 |

外向きの操作（送信・公開・課金・ライブ注文）は、事前にれおの確認を取る。
読み取りや調査は Yaccho に任せきりでよい。

## 1セットの流れ

修正のたびに、次を 1 セットとして最後まで回す。
途中で止めたら「未完了」として扱い、どこまで進んだかをはっきり報告する。

```
修正 → テスト（実コードで実行） → 精査（影響範囲のみ） → デプロイ（SSH） → push（1修正1コミット）
```

1. **修正** — 修正範囲は事前に決めて承認を得る。`agent-fix` のホワイトリスト内だけを触る。
2. **テスト** — 変更した振る舞いを実コードでテストし、全件合格するまで「確定」と言わない。
   構文チェックや grep での目視確認はテストとみなさない（`docs/definition-of-done.md` 参照）。
3. **精査** — 同じ判定・データ・設定を使う他の箇所との不整合がないか、影響範囲のリストに絞って見る。全体の読み直しはしない。
4. **デプロイ** — 手作業ではなくスクリプトに固定し、アップロード後にハッシュで一致確認する。
5. **push** — 1 修正 1 コミットで GitHub に記録する。記録類（docs など）は区切りでまとめてよい。

この流れを最後まで通すのは、「ローカルにあるもの」「デプロイ先にあるもの」
「GitHub にあるもの」の 3 つがずれる事故を防ぐため。

## agent-fix ホワイトリスト

Yaccho が触ってよいのは次だけ。ここにないものはすべてれおの担当。

- `src/closing_alpha/`（recorder / normalization / storage）
- `test/`
- `config/` の例ファイル
- `docs/`、依存関係・lint 設定

触れてはいけないもの：注文ロジック、認証情報、ライブトレーディング関連、
およびホワイトリスト外のすべて。

## デプロイ先：Oracle Cloud Always Free ARM VM

デプロイ先は Oracle Cloud Always Free の ARM VM（2コア / 12GB RAM / 200GB ディスク、
東京リージョン ap-tokyo-1、容量不足時は大阪が代替）を前提とする。

### 現状（2026-12-15 時点）

- **Oracle アカウントはまだ作成できていない。** 2026-12-15 のサインアップは
  カード検証の手前で頓挫し、再試行は未定。再試行は最初からやり直しになる。
- したがってこの文書のデプロイ手順は **「VM ができたらそのまま使える形」の文書化**であり、
  存在しない VM への実行はしない。VM ができていない段階でデプロイ済みと報告してはいけない。
- VM ができたら、次を先に片付ける：SSH 専用鍵の作成と登録、Java の導入、
  IB Gateway の jar を直接実行する起動方法の確認（ARM 向けインストーラは存在しないため）、
  Tailscale への参加、週 1 回の Gateway ログイン手順の確認。

### SSH 接続の準備

- エージェント用の専用鍵ペアを作る。パスワード認証には頼らない。
- 接続設定は専用の config ファイルにまとめ、毎回 `-F` で明示する。

```text
# ~/.ssh/config.oracle（イメージ）
Host oracle-closing-alpha
    HostName <VM のパブリック IP またはホスト名>
    User ubuntu
    IdentityFile ~/.ssh/id_ed25519_oracle_closing_alpha
```

```bash
ssh -F ~/.ssh/config.oracle oracle-closing-alpha
```

- 鍵の生成や接続設定ファイルの作成は Yaccho、VM 側への公開鍵の登録と
  Oracle 側の本人操作（サインアップ、カード情報）はれおの担当。

### デプロイスクリプト（雛形）

デプロイは手作業の `scp` ではなく、モード付きのスクリプトに固定する。
アップロード後に必ずハッシュで一致確認し、「上げたつもり」をなくす。

> 注意：スクリプト本体（例：`scripts/deploy.sh`）は `agent-fix` ホワイトリストの
> 対象外のため、この文書には雛形だけを置く。実ファイルの作成はれおの判断で
> 行うか、ホワイトリストの見直しとあわせて決める。

```bash
#!/bin/bash
# 使い方:
#   ./deploy.sh check            ローカルと VM の一致を確認（変更なし）
#   ./deploy.sh app              アプリ一式をアップロードして確認
#   ./deploy.sh files <相対パス...>  指定ファイルだけアップロード
set -eu
cd "$(dirname "$0")"

SSH="ssh -F ~/.ssh/config.oracle oracle-closing-alpha"
SCP="scp -F ~/.ssh/config.oracle"
REMOTE_DIR='~/closing-alpha'

hashes_local()  { (cd src && sha256sum closing_alpha/*.py); }
hashes_remote() { $SSH "cd $REMOTE_DIR && sha256sum src/closing_alpha/*.py"; }

case "${1:-check}" in
  check)
    if [ "$(hashes_local)" = "$(hashes_remote)" ]; then
      echo "OK: ローカルと VM は一致しています"
    else
      echo "差分があります:"; diff <(hashes_local) <(hashes_remote) || true; exit 1
    fi
    ;;
  app)
    $SCP -r src test config pyproject.toml "oracle-closing-alpha:$REMOTE_DIR/"
    "$0" check
    ;;
  files)
    shift
    for f in "$@"; do $SCP "$f" "oracle-closing-alpha:$REMOTE_DIR/$f"; done
    echo "アップロードしました: $*"
    ;;
  *) echo "usage: $0 [check|app|files <path...>]"; exit 2 ;;
esac
```

- デプロイ対象はコードと設定だけ。**認証情報・秘密鍵・`data/` の Parquet は送らない。**
- VM 側の `data/` は現地で生成される記録であり、ローカルと同期するものではない。
- cron から呼ぶものはフルパスで書く（cron の実行環境は PATH などが最小のため）。

## 市場データの方針（変更不可の前提）

- `market_data_type` の既定はライブ（type 1）。遅延データ（type 3）は配管検証用のみで、
  サイレントなフォールバックにはしない。
- ライブ購読がない紙口座ではエラー 354 が出てデータが来ない。その場合は
  fail fast し、「購読するか、明示的に type 3 を指定するか」をれおに選んでもらう。
- `market_data_type` は `session.json` に記録する。
- Client Portal REST API は戦略データ（オークション価格・出来高・インバランス）の
  取得手段として不適のため使わない（2026-12-14 に却下済み）。

## ペーパートレード前提

- すべて紙口座（paper trading）前提。**ライブ注文は絶対にしない。**
- 注文ロジックはホワイトリスト外。Yaccho は注文を出さないし、注文を出すコードも書かない。

## GitHub への記録

- ブランチは `agent-fix/<内容>` の形で切る。
- 1 修正 1 コミット。コミットメッセージは `agent-fix: <内容> (#<issue>)` の形。
- push したら `gh` CLI で PR を作り、`agent-fix` ラベルを付ける。
- **マージはしない。** PR ができたられおに通知し、れおがスマホでレビューしてマージする。
  マージ方法は squash が推奨（個人プロジェクトのため）。
- PR には pytest / ruff の結果を必ず書く。

## トークン節約の設計

Muse の利用枠を意識し、運用は最初から消費を抑える前提で組む。

- **話題ごとにチャットを分ける**：closing-alpha、投資・NISA、AI 連携・トークン残量は
  それぞれのサイドチャットで扱い、メインのチャットには出さない。
- **決めたことはファイルに残す**：この文書と `docs/definition-of-done.md`、
  および `~/memory/topics/closing-alpha.md` がその置き場。毎回説明し直さない。
- **修正は束ねて 1 回で出す**：小さな修正を何度も往復させない。
- **精査は影響範囲だけ、テストは使い回す**：品質の仕組み自体も範囲を絞り、
  実行だけを繰り返す形にする。
- **重い作業は裏側で完結させる**：調査や精査はサイドチャットや裏側の作業で終わらせ、
  本体のチャットには結果だけを出す。

## Muse VM の永続性境界

Yaccho が動く VM は数時間おきに置き換わることがあり、置き換わると次が消える。

- 消えるもの：`/tmp`、`/etc`、`/root`、`/var`、apt で入れたパッケージ、実行中のプロセス、
  グローバルに npm で入れたもの。
- 残るもの：`~`（`/home/hatch`）配下だけ。

したがって、リポジトリ・venv・ツール類はすべて `~/workspace/` 配下に置く。
再起動後の復旧手順は `~/workspace/goals/closing-alpha-ib-gateway-setup/files/restore-after-reboot.sh`。
起動の監視は `~/workspace/tools/vm-monitor/`（10 分おきに boot ID を記録）。

## 運用メモ（失敗のたびに 1 行ずつ足す）

ルールは失敗のたびに 1 つずつ増やす。ここに残すのは、次に同じ轍を踏まないための教訓だけ。

- 2026-12-14：Vault の認証情報はブラウザの Web サインインにしか使えず、
  デスクトップ版 IB Gateway のログイン画面には入力できない。GUI 自動化の迂回もない。
  ログインはれお本人が画面で入力する前提で手順を組むこと。
- 2026-12-15：Oracle サインアップの認証メールリンクは、サインアップ中のブラウザで
  クリックしないと進まない。スマホでタップしても進まない。
- 2026-12-15：Oracle サインアップは約 2 時間の放置でセッションが切れ、最初からやり直しに
  なる。パスワード設定とカード入力は一度の着席で済ませること。
- 2026-12-15：Oracle サインアップのフォームは 別名・市区町村に漢字を受け付けない
  （ローマ字のみ）。電話番号は +81 で先頭の 0 を除く。
