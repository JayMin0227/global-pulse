# Global Pulse

世界の報道で言及された国・地域を、15分単位の世界地図で確認できます。日本語 UI で国・地域を選ぶと、ユニーク記事件数、元記事へのリンク、GDELT の観測時刻を表示します。

## ローカルで試す

uv をインストールして、リポジトリのルートで以下を実行します。`uv sync --locked` は `.python-version` が指定する Python 3.12 で仮想環境を作り、`uv.lock` の依存関係を同期します。同期後のサンプル生成とテストはオフラインでも実行できます。 [uv のインストール手順](https://docs.astral.sh/uv/getting-started/installation/)

```sh
uv sync --locked
uv run --no-sync python -m unittest discover -s tests -v
uv run --no-sync python -m pipeline.site --sample tests/fixtures/20260501120000.gkg.tsv
uv run --no-sync python -m http.server 8000 --directory public
```

ブラウザで `http://localhost:8000/` を開きます。「サンプルデータ」が表示され、日本を選ぶと 9 件、米国は 8 件、南極は 0 件になります。例示リンクには `example.org` を使用します。JavaScript の構文確認は Node.js で `node --check web/app.js` を実行します。

実データは GDELT に接続できる環境で次のコマンドを実行します。同じコマンドを再実行すると、そのディレクトリ内の直前の正常データを引き継ぎます。

```sh
uv run --no-sync python -m pipeline.site --output public/live
uv run --no-sync python -m http.server 8000 --directory public/live
```

依存関係を変更するときは `pyproject.toml` を更新し、`uv lock` で `uv.lock` を再生成して両方をコミットします。テストと公開の GitHub Actions でも `uv sync --locked` を実行します。

## データの流れ

1. **収集** `pipeline/ingest.py` が GDELT 2.0 の `lastupdate.txt` から最新の GKG バッチを特定し、ZIP を一時領域に取得します。接続と読み取りのタイムアウト、サイズ上限を設け、配信元のサイズと MD5 が一致した ZIP を集計に渡します。
2. **加工・集計** `pipeline/transform.py` が GKG の URL、観測時刻、地名フィールドを抽出します。URL のホストとポートを正規化し、フラグメント、代表的なトラッキング項目、認証やメールアドレスに使われる既知のクエリ項目を除きます。記事の URL から SHA-256 の ID を作り、`pipeline/aggregate.sql` が DuckDB で記事 ID と国・地域の組み合わせを一度だけ数えます。複数の国・地域に言及した記事はそれぞれに計上します。
3. **可視化** `web/` の HTML、CSS、JavaScript が集計 JSON と同梱の地図を読み込みます。地図は Canvas に描画し、キーボードでも国・地域を選べるように選択欄を用意しています。ブラウザから GDELT や地図タイルのサービスへのリクエストは発生しません。

### JSON の契約と表示

| ファイル | 内容 |
| --- | --- |
| `snapshot.json` | `schema_version`、`status`（`ok` または `sample`）、正常取得時刻 `generated_at_utc`、`source_batch_time_utc`、開始を含み終了を含まない `window_start_utc` / `window_end_utc`、言及のあった国・地域の `countries` を保存します。 |
| `status.json` | `schema_version`、最終試行時刻 `checked_at_utc`、`status`（`ok`、`sample`、`error`）を保存します。失敗時にも更新できます。 |

時刻は UTC で、記事の観測時刻は GDELT が記録した時刻です。各国・地域のキーは ISO 3166-1 alpha-2 コードで、`unique_article_count` と最大8件の `article_links` を持ちます。リンクには `article_id`、`source_url`、`observed_at_utc` が含まれます。

- **0 件** は、有効なスナップショットがあり、対応表にある国・地域の言及を検出しなかった状態です。**データなし** は、スナップショットがない場合や、その国・地域が対応表にない場合に表示します。
- 最新ウィンドウの終了から45分を超えると **古いデータ** と表示します。**取得失敗** は最終試行の状態を表し、直前の正常データを表示し続ける場合にも明示します。**サンプルデータ** は取得時刻と記事の実データ表示から区別します。
- 公開処理では各実行で最新バッチ1つを扱います。公開サイトでの過去分の自動再収集・履歴表示は未実装です。件数は GDELT が観測した言及量で、国・地域・言語・媒体によって収集範囲が異なります。危険度、世論、事実の確実性の指標としては使えません。

## 非公開の履歴保存・再処理

公開処理から独立した手動コマンドです。Linuxで `uv sync --locked` 後に次を実行すると、固定サンプルを `.history/` に保存し、DuckDBで期間集計を再計算できます。

```sh
uv run --no-sync python -m history sample
uv run --no-sync python -m history query 20260501120000 20260501121500 --sample
```

手動Actions **Private GKG history** の既定も固定サンプルです。S3互換保存は初期状態で無効です。外部保存、定期実行、課金設定は別途承認が必要です。 [履歴の手順・上限・復旧](docs/history-storage.md) · [技術選定](docs/adr/0001-history-storage.md)

## GitHub Pages での公開

公開リポジトリで、リポジトリの **Settings → Pages → Build and deployment → Source** を **GitHub Actions** に設定します。マージ後に **Update news and publish Pages** を手動実行でき、その後は UTC の毎時 07、22、37、52 分に定期実行します。Actions の混雑や GDELT の配信により遅れる場合があります。初回公開には正常な GDELT バッチが必要です。

テスト用ワークフローと、収集・公開ワークフローは独立しています。収集ジョブは Pages にある直前の正常な JSON を読み込み、公開ジョブが静的ファイルをひとまとめにデプロイします。取得失敗時に直前の JSON を確認できれば、同じ JSON とエラー状態を公開し、Actions の実行結果にも失敗を記録します。確認できない場合は失敗した実行からデプロイしません。ZIP と未加工データは一時領域に置き、Git へコミットしません。

取得ログの `stage=manifest` は `lastupdate.txt`、`stage=archive` は ZIP を指します。HTTP エラーにはステータス、試行回数、判明している対象バッチの UTC 時刻が出ます。一時的な通信エラーは各マニフェスト取得と ZIP 取得でそれぞれ最大3回まで試行します。ZIP が連続で 404 になる場合は、15秒、30秒と待ってマニフェストを読み直します。取得対象と同時刻か、より新しいバッチが示されれば最新のサイズとチェックサムを使います。対象が切り替わっても ZIP の試行上限は合計3回です。マニフェストの 404 や、どちらの処理でも 403 はその時点で失敗として扱います。

公開リポジトリの標準 GitHub-hosted runner と GitHub Pages、GDELT の公開データ、ローカルの DuckDB を選びました。公開リポジトリの無料提供条件では月額の追加費用が発生せず、有料 API、API キー、外部データベース、常時稼働サーバーを用意せずに運用できます。Actions と Pages の無料提供条件は将来変更される場合があります。

## データの出典とライセンス

- **GDELT 2.0 GKG** の公開データから URL、言及された場所、観測時刻を利用します。記事本文は元サイトで参照します。地名は `V2Locations`（空欄時は `Locations`）の FIPS 国コードから抽出します。 [GDELT Project](https://www.gdeltproject.org/data.html#rawdatafiles) · [GKG コードブック](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf)
- **Natural Earth v5.1.2、1:50m の地形・境界データ**はパブリックドメインです。地図と、属性の `FIPS_10` / `ISO_A2_EH` から作った対応表を同梱しています。Natural Earth の境界は同データセットの表現に基づきます。複数の現行 ISO コードに対応する旧コード `NT`、ISO 3166-1 alpha-2 に含まれないコード、未知のコードは割り当てず、記録します。 [Natural Earth の利用条件](https://www.naturalearthdata.com/about/terms-of-use/) · [v5.1.2 データ](https://github.com/nvkelso/natural-earth-vector/tree/v5.1.2/geojson)
- **DuckDB** は MIT ライセンスです。地図生成時だけ使用する **D3 Geo** とその依存パッケージは ISC ライセンスです。 [DuckDB](https://github.com/duckdb/duckdb/blob/main/LICENSE) · [D3 Geo](https://github.com/d3/d3-geo/blob/main/LICENSE)

地図を再生成するときは Natural Earth v5.1.2 の `ne_50m_admin_0_map_units.geojson` と `ne_50m_admin_0_countries.geojson` を取得し、次のコマンドを実行します。国内の複数ポリゴンを同じ ISO コードに紐づけ、一部の小領域は概略位置を点で表示します。

```sh
npm ci --prefix scripts/geography
node scripts/geography/generate.mjs ne_50m_admin_0_map_units.geojson ne_50m_admin_0_countries.geojson
```
