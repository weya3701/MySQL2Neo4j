# MySQL to Neo4j 資料庫遷移工具

這是一個以設定檔驅動的 ETL 工具，用來把 MySQL 關聯式資料庫的資料搬進 Neo4j 圖形資料庫。

整個流程寫在 YAML 設定檔裡，包括資料來源、欄位轉換、資料清理規則，以及要建立的節點 (Node) 與關聯 (Relationship)。工具用 SQLAlchemy 讀取資料，用官方 `neo4j` Python driver 以 `UNWIND … MERGE` 批次寫入 Neo4j。

> 2.0 版是全面改寫，與 1.x 有不相容的地方，升級前請先看[從 1.x 升級](#從-1x-升級)。

## 核心功能

* **設定檔驅動**：ETL 邏輯全部寫在 YAML，啟動時先完整驗證，打錯欄位名稱會立刻報錯並指出位置。
* **穩定的分頁讀取**：單一主鍵的資料表採用 keyset 分頁 (`WHERE pk > :last ORDER BY pk`)，不會漏資料或重複，深分頁也不會變慢。
* **先節點、後關聯**：先把所有節點寫完，再寫關聯，因此關聯的起訖節點一定已經存在。找不到起訖節點的關聯會被記錄下來，不會悄悄遺失。
* **共用查詢**：讀同一張表、條件也相同的多個設定，每頁只查詢一次，而且只 `SELECT` 實際需要的欄位。
* **索引或唯一性約束**：啟動時依 merge key 一次建好索引 (`index`) 或唯一性約束 (`constraint`)。
* **可靠性**：只對暫時性錯誤（斷線、deadlock、Neo4j 暫時無法服務）做指數退避重試；中斷後可以用 `--resume` 從 checkpoint 接續。
* **壞資料隔離**：Neo4j 拒收某些資料列時，只把那幾筆挑出來記錄，同一批的其他資料照常寫入。
* **匯入後核對**：可以重新讀取來源，逐筆比對 Neo4j 中的節點與關聯，找出遺漏、屬性不一致或重複的資料。
* **平行處理**：`--workers N` 讓不同資料來源、不同目標的工作同時進行，並在寫入時預先讀取下一頁；會互相衝突的寫入仍依序執行。
* **多資料來源**：YAML 的 `env` 可以指定不同的 MySQL 連線設定。
* **安全性**：密碼會自動做 URL 編碼，不會出現在日誌中；Cypher 識別字一律以反引號跳脫。

## 安裝

需要 Python 3.10 以上，以及 Neo4j 4.4 以上（`schema_mode: constraint` 需要 Neo4j 5 以上）。

```bash
pip install -r requirements.txt   # 已鎖定版本的相依套件
pip install -e . --no-deps        # 安裝 mysql2neo4j 指令
```

## 設定環境變數

複製 `.env.example` 為 `.env` 再填入連線資訊。`.env` 已列入 `.gitignore`，請勿 commit。

```env
# SQL 環境 "ETLSQL"（YAML 預設的 env）
host=127.0.0.1:3306
dbaccount=etl
dbpasswd=change-me          # 特殊字元（@ : / 等）會自動做 URL 編碼
db=demo
data_base_model=examples.sql_models      # SQLAlchemy 模型所在的模組
formatter_base_model=examples.formatters # 選用：formatter_model 類別所在的模組
# dbengine=mysql+pymysql://{dbaccount}:{dbpasswd}@{host}/{db}   # 選用，這是預設值

# Neo4j
neo_conn=bolt://127.0.0.1:7687
neo_account=neo4j
neo_token=change-me
# neo_database=neo4j        # 選用
```

**多個 SQL 環境**：YAML 寫 `env: CRM` 時，程式會讀 `CRM_host`、`CRM_dbaccount`、`CRM_dbpasswd`、`CRM_db`、`CRM_data_base_model`（以及選用的 `CRM_dbengine`、`CRM_formatter_base_model`）。只有預設環境 `ETLSQL` 能使用不加前綴的名稱。缺少必要的變數時，程式會列出缺少的變數名稱並結束。

## 撰寫遷移設定 (YAML)

完整範例見 [`yaml/demo.yaml`](yaml/demo.yaml)，搭配的 SQLAlchemy 模型在 [`examples/sql_models.py`](examples/sql_models.py)。

```yaml
description: "示範設定"
offset: 0            # 第一頁之前略過的筆數
limit: 5000          # 每頁筆數（可用 --batch-size 覆寫）
schema_mode: index   # index（預設）| constraint（唯一性約束）| none

nodes:
  - env: ETLSQL               # 環境名稱，預設為 ETLSQL
    model_name: DemoUser      # data_base_model 模組中的 SQLAlchemy 類別
    formatter_conf:           # 欄位對應：{來源屬性: 輸出屬性}
      attrs:
        fullname: 完整姓名
        age: 年齡
        idcode: 客戶編碼
    model_conditions:         # 選用的篩選條件
      - attr: created_at
        operation: gte        # eq | ne | lt | gt | lte | gte | in
        value: 7
        value_type: DateTime  # DateTime：value 代表「N 天前的 00:00」
    mode: and                 # 多個條件之間的關係：and | or
    df_action_map:            # 依照寫出的順序執行
      deduplicates: [客戶編碼]          # 重複時保留最後一筆
      remove_empty_rows: [完整姓名]     # 移除這些欄位為空的資料列
      filter_column: [完整姓名, 年齡]   # 只保留這些欄位
    merge_keys: [客戶, 完整姓名]       # [Label, 屬性, ...]：MERGE 的依據
    node_label: [客戶]                 # 額外加上的 Label
    map_create_mode: merge             # merge（預設）| create

relations:
  - model_name: DemoUser
    relation_name: 客戶-其他資訊      # 關聯類型
    start_key: 完整姓名               # 資料列中代表起點鍵值的欄位（可為清單）
    end_key: 姓名
    formatter_conf:
      attrs: {fullname: 完整姓名, name: 姓名}
    start_node_key: [客戶, 完整姓名]  # 起點節點的 [Label, 屬性, ...]
    end_node_key: [客戶其他資訊, 姓名]
```

補充說明：

* `formatter_conf` 與 `formatter_model` 擇一使用。`formatter_model` 指定 `formatter_base_model` 模組中一個繼承 `neo4jmodels.base.Model` 的類別（範例見 [`examples/formatters.py`](examples/formatters.py)）；兩者都不設定時，會輸出模型的所有欄位。
* merge key、`start_key` 或 `end_key` 為空的資料列會略過，並記錄在日誌中。
* `DECIMAL` 會轉成浮點數，`JSON` 物件會轉成字串；日期與時間型別會原樣寫入。
* `map_create_mode: create` 每次執行都會新增資料，不具冪等性：重試或用 `--resume` 接續時可能產生重複資料。需要可以重複執行時，請使用 `merge`。

## 執行

```bash
mysql2neo4j yaml/demo.yaml                     # 或：python neoImport.py yaml/demo.yaml
mysql2neo4j yaml/demo.yaml --dry-run           # 只讀取與轉換，不寫入 Neo4j
mysql2neo4j yaml/demo.yaml --only nodes        # 只匯入節點（或 relations）
mysql2neo4j yaml/demo.yaml --batch-size 2000
mysql2neo4j yaml/demo.yaml --resume            # 從上次中斷的位置繼續
mysql2neo4j yaml/demo.yaml --verify            # 匯入後逐筆核對
mysql2neo4j yaml/demo.yaml --verify-only       # 不匯入，只核對目前的圖
mysql2neo4j yaml/demo.yaml --workers 4         # 平行處理
```

| 選項 | 說明 |
| --- | --- |
| `--dry-run` | 不連線 Neo4j，只記錄會執行的 Cypher（搭配 `--log-level DEBUG` 可看到完整語句） |
| `--batch-size N` | 每頁筆數，會覆寫 YAML 的 `limit` |
| `--only nodes\|relations` | 只執行其中一個階段 |
| `--resume` | 讀取 `logs/<設定檔名>.checkpoint.json`，跳過已完成的部分，從記錄的游標繼續 |
| `--verify` | 匯入完成後，核對圖資料與來源是否一致 |
| `--verify-only` | 不匯入，只做核對 |
| `--max-rejects N` | 被拒收的資料列超過 N 筆就停止匯入，預設不限制 |
| `--workers N` | 平行處理的工作數，預設為 1（完全依序執行） |
| `--log-dir DIR` | 日誌與 checkpoint 存放的資料夾，預設為 `logs/`（不存在時會自動建立） |
| `--log-level` | `DEBUG`、`INFO`、`WARNING`、`ERROR` |
| `--env-file FILE` | dotenv 檔案，預設為 `.env` |
| `--retries N` | 暫時性錯誤的最多嘗試次數，預設為 5 |

日誌會同時輸出到終端機與 `logs/<設定檔名>.log`，每一行都有時間戳記。結束時會印出每個設定的統計：讀取筆數 `read`、被 `df_action_map` 篩掉的筆數 `filtered`、因鍵值為空而略過的筆數 `skipped`、寫入筆數 `written`，以及找不到起訖節點的關聯筆數 `unmatched`。

結束代碼：

| 代碼 | 意義 |
| --- | --- |
| `0` | 成功，而且（若有核對）圖資料與來源一致 |
| `1` | 失敗；匯入的 checkpoint 會保留，可以用 `--resume` 繼續 |
| `2` | 設定或環境變數有錯誤 |
| `3` | 執行完成，但有資料沒有進入圖中：有資料列被拒收、有關聯找不到起訖節點，或核對發現差異 |

### 平行處理

`--workers N` 開啟平行處理，匯入與核對都適用：

* **節點與關聯的先後順序不變**：所有節點寫完後才開始寫關聯，平行只發生在同一個階段之內。
* **不同資料來源的群組同時處理**，同一頁資料的多個設定也會同時寫入。
* **讀寫重疊**：寫入目前這一頁時，會在背景先讀取下一頁。
* **最多 N 個 Neo4j 交易同時執行**；MySQL 連線池也會依 N 調整大小。
* **避免重複資料**：沒有唯一性約束時，兩個交易同時 MERGE 同一個 Label＋鍵值，可能各自建立一個節點。因此程式會自動把寫入同一個 Label 的工作排在同一條執行線上依序執行；merge 模式的關聯則依關聯類型依序執行。
  * 使用 `schema_mode: constraint` 時有唯一性約束保護，同一個 Label 也可以平行寫入。
  * `map_create_mode: create` 不會互相衝突。
* **出錯時**：任一工作失敗，其他工作會在處理完目前這一頁後停止，checkpoint 仍維持一致，可以用 `--resume` 接續。

效果取決於設定的結構：設定讀取的資料來源越多、寫入的目標越分散，加速越明顯。在一台 4 核心、同時執行 MySQL 與 Neo4j 的機器上，以 6 萬筆資料實測 `--workers 4`：

| 設定 | 匯入 | 核對 |
| --- | --- | --- |
| `yaml/demo.yaml`（1 個來源群組） | 8.1 秒 → 6.3 秒 | 7.1 秒 → 5.2 秒 |
| 4 個不同條件的來源群組 | 3.0 秒 → 1.8 秒 | 3.0 秒 → 2.2 秒 |

Python 的執行緒無法平行執行 CPU 密集的運算。這套工具的大部分時間花在等待資料庫，所以仍有效果；但 worker 數超過資料庫伺服器能同時處理的量時，就不會再變快。

### 壞資料隔離

有些值 Neo4j 無法儲存，例如含有 null 的清單、型別混雜的清單、超過 64 位元的整數，或違反唯一性約束的資料。以前只要一筆有問題，整頁都會失敗；現在程式會把該批資料對半切開重試，直到找出有問題的那幾筆，其餘資料照常寫入。

* 被拒收的資料列寫在 `logs/<設定檔名>.rejects.jsonl`，每行一筆，包含錯誤代碼、錯誤訊息與完整的資料內容。
* 統計中的 `rejected` 是被拒收的筆數，結束代碼為 `3`。
* 如果整頁都失敗，或已有 10 筆逐筆失敗而沒有任何一筆成功，程式會判定這是設定或資料模型的問題，不是個別壞資料，因此直接停止，避免把整頁資料都當成壞資料。
* 只有和資料值有關的錯誤才會這樣處理；Cypher 語法錯誤、權限錯誤等仍會直接停止。

修正資料後，用 merge 模式重跑即可補上這些資料列。

### 匯入後核對

`--verify`（或 `--verify-only`）會用與匯入完全相同的方式重新讀取來源（相同的 formatter、`df_action_map` 與鍵值篩選），再把每一頁連同預期值送到 Neo4j 逐筆比對。比對在資料庫端進行，只回傳有問題的資料列，因此傳輸量很小：

| 項目 | 意義 |
| --- | --- |
| `missing` | 找不到該鍵值的節點或關聯 |
| `unmatched` | （關聯）起點或終點節點不存在 |
| `mismatched` | 節點或關聯存在，但有屬性值和來源不同 |
| `duplicated` | 同一個鍵值對應到不只一個節點或關聯 |
| `graph_total` | 圖中該 Label 或關聯類型的總數，僅供參考，可用來發現來源以外的多餘資料 |

* 以上都以不重複的鍵值計算。同一個鍵值在來源出現多次時，只比對最後一筆，因為匯入時最後寫入的就是那一筆。
* 差異明細寫在 `logs/<設定檔名>.verify.jsonl`，屬性不一致時會列出各欄位的來源值與圖中的值。
* 以 `map_create_mode: create` 建立的節點沒有鍵值，無法逐筆比對，只會回報 `graph_total`。
* 核對需要再讀一次完整的來源，並對 Neo4j 做一次查詢，所需時間約與匯入相當。

## 專案結構

```
.
├── neo4jmodels/
│   ├── base/          # Model / Field：自訂 formatter 用的基礎類別
│   ├── cli.py         # 命令列入口
│   ├── config.py      # YAML 結構定義與驗證（pydantic）
│   ├── env.py         # 環境變數（多個 SQL 環境、Neo4j）
│   ├── source.py      # SQL 讀取、篩選條件、keyset 分頁
│   ├── formatter.py   # 欄位轉換
│   ├── transforms.py  # 去重、移除空值、篩選欄位、型別轉換
│   ├── cypher.py      # Cypher 語句產生（含識別字跳脫）
│   ├── sink.py        # Neo4j 寫入 / dry-run
│   ├── pipeline.py    # 執行流程：分組、先節點後關聯、統計
│   ├── rejects.py     # 壞資料判斷與記錄
│   ├── verify.py      # 匯入後核對
│   ├── concurrency.py # 平行處理：執行線分組、交易數上限
│   ├── retry.py       # 暫時性錯誤重試
│   └── checkpoint.py  # 斷點續跑
├── examples/          # 範例 SQLAlchemy 模型、formatter、示範資料
├── yaml/demo.yaml     # 範例設定
├── tests/             # 單元測試與整合測試
├── docker-compose.yml # 本機 MySQL + Neo4j
└── neoImport.py       # 相容 1.x 的入口
```

## 開發

```bash
pip install -r requirements-dev.txt -e . --no-deps
ruff check . && ruff format --check . && mypy
pytest                                  # 單元測試（使用 SQLite，不需要外部服務）

docker compose up -d                    # 啟動 MySQL 與 Neo4j
M2N_IT=1 IT_MYSQL_PASSWORD=etl-pass pytest -m integration   # 整合測試會重建 demo_user 並清空 Neo4j
```

要更新鎖定的版本時：

```bash
uv pip compile pyproject.toml -U -o requirements.txt --python-version 3.10
```

```bash
uv pip compile pyproject.toml -U --extra dev -o requirements-dev.txt --python-version 3.10
```

GitHub Actions（`.github/workflows/ci.yml`）會執行 lint、型別檢查，以及在 Python 3.10 和 3.13 上連同 MySQL、Neo4j 服務跑整合測試。

## 從 1.x 升級

* **py2neo → neo4j driver、移除 pandas**：相依套件請重新安裝。`DataFrameActor`、`node_map_factory`、`node_data_factory` 等模組已移除。
* **YAML 會嚴格驗證**：未知的欄位會直接報錯，不再被忽略或反覆重試。`model_conditions` 中無法辨識的 `operation`、`mode`，以及模型中不存在的屬性，也都會報錯。
* **關聯改在所有節點完成後才寫入**：結果比 1.x 完整，因為 1.x 會漏掉起訖節點位於後面分頁的關聯。
* **自訂 formatter 的 `Model`/`Field`**：
  * 寫法不變。
  * `Field` 的 `call` 參數已移除。
  * `column_type` 現在真的會轉換型別，預設 `None` 表示不轉換。
  * `default_value` 可以是函式。
  * 指定的 formatter 類別找不到時會報錯，不再悄悄改為輸出原始資料。
* **日誌**：
  * 改為標準 logging 格式並附上時間戳記。
  * 檔名取自設定檔名，例如 `yaml/demo.yaml` 會寫入 `logs/demo.log`。
  * 不再把 Neo4j 連線資訊印到 stdout。
* **索引**：新的索引名稱為 `m2n_index_<Label>_<屬性>`。1.x 以 Label 命名的舊索引，因為涵蓋相同的 Label 與屬性，所以會被沿用，不會重複建立。
