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
* **增量同步與刪除同步**：只讀取上次執行後有變動的資料列；來源中被標記刪除（軟刪除）或實際刪除（硬刪除）的資料，也會從圖中移除。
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
      deduplicates: [客戶編碼]          # 重複時保留最後一筆（以整個來源為範圍，不只同一頁）
      remove_empty_rows: [完整姓名]     # 移除這些欄位為空的資料列
      filter_column: [完整姓名, 年齡]   # 只保留這些欄位
    merge_keys: [客戶, 完整姓名]       # [Label, 屬性, ...]：MERGE 的依據
    node_label: [客戶]                 # 額外加上的 Label
    map_create_mode: merge             # merge（預設）| create
    incremental:                       # 選用：只讀取有變動的資料列（見「增量同步與刪除」）
      column: updated_at
      lookback: 300                    # 每次往前多讀 300 秒
    delete_when:                       # 選用：符合所有條件的資料列會從圖中刪除
      - {attr: is_deleted, value: 1}
    hard_deletes: false                # 選用：--sync-deletes 時，刪除來源已不存在的節點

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
* `deduplicates` 以整個來源為範圍，保留每個鍵值在讀取順序（主鍵順序）中的最後一筆，詳見下方「跨頁去重」。
* `map_create_mode: create` 每次執行都會新增資料，不具冪等性：重試或用 `--resume` 接續時可能產生重複資料。需要可以重複執行時，請使用 `merge`。

### 跨頁去重

資料是一頁一頁讀取與寫入的。重複的資料列如果分散在不同頁，只在每一頁內去重是不夠的，因此程式會視情況處理：

* **merge key 包含在 `deduplicates` 的欄位中**（例如兩者都是 `客戶編碼`）：重複的資料列寫入的是同一個節點，後面那頁會覆寫前面的結果，最後留下的就是最後一筆。只需要在每頁內去重，不必額外讀取。
* **其他情況**：merge key 不在 `deduplicates` 中（例如 `yaml/demo.yaml` 以 `客戶編碼` 去重，卻以 `完整姓名` 合併）、使用 `map_create_mode: create`，或 `remove_empty_rows` 排在 `deduplicates` 之後。這時較早的重複資料列會多建立一個節點，或留下本來不該存在的資料。因此程式會先完整讀取一次來源，記下每個去重鍵值最後一筆的主鍵，正式讀取時再略過已被後面資料列取代的資料。
  * 這一輪只讀取與轉換，不寫入；在 6 萬筆的範例上約多花 0.6 秒。記憶體用量與不重複的鍵值數成正比。
  * 匯入、核對（`--verify`）與硬刪除清掃都使用相同的結果，所以被取代的資料列不會被核對為「遺漏」，清掃時則視為不存在。
  * 搭配 `incremental` 時，這一輪仍會讀取整個來源，因為某個鍵值的最後一筆可能不在本次的讀取範圍內。想省下這次讀取，可以把 merge key 加入 `deduplicates`。
  * 這一輪結束後才新增的資料列，不會被略過。
* 注意：如果節點設定有去重，但產生關聯的設定沒有，被取代的資料列仍會產生關聯，而找不到起點或終點節點（`unmatched`）。這種情況請在關聯設定使用相同的 `deduplicates`。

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
mysql2neo4j yaml/demo.yaml --full              # 增量同步的設定也讀取全部資料
mysql2neo4j yaml/demo.yaml --sync-deletes      # 匯入後刪除來源已不存在的資料
```

| 選項 | 說明 |
| --- | --- |
| `--dry-run` | 不寫入 Neo4j，只記錄會執行的 Cypher（搭配 `--log-level DEBUG` 可看到完整語句）；除非同時使用 `--sync-deletes`，否則不會連線 Neo4j |
| `--batch-size N` | 每頁筆數，會覆寫 YAML 的 `limit` |
| `--only nodes\|relations` | 只執行其中一個階段 |
| `--resume` | 讀取 `logs/<設定檔名>.checkpoint.json`，跳過已完成的部分，從記錄的游標繼續 |
| `--verify` | 匯入完成後，核對圖資料與來源是否一致 |
| `--verify-only` | 不匯入，只做核對 |
| `--max-rejects N` | 被拒收的資料列超過 N 筆就停止匯入，預設不限制 |
| `--workers N` | 平行處理的工作數，預設為 1（完全依序執行） |
| `--full` | 忽略增量同步的水位線，讀取全部資料（水位線仍會更新） |
| `--sync-deletes` | 匯入後執行刪除清掃（只處理設定了 `hard_deletes` 的 Label 或關聯類型）；搭配 `--dry-run` 時只列出，不刪除 |
| `--max-delete-ratio R` | 清掃要刪除的數量超過圖中總數的 R 倍時拒絕刪除，預設為 0.5 |
| `--state-dir DIR` | 增量同步水位線的存放資料夾，預設為 `state/` |
| `--log-dir DIR` | 日誌與 checkpoint 存放的資料夾，預設為 `logs/`（不存在時會自動建立） |
| `--log-level` | `DEBUG`、`INFO`、`WARNING`、`ERROR` |
| `--env-file FILE` | dotenv 檔案，預設為 `.env` |
| `--retries N` | 暫時性錯誤的最多嘗試次數，預設為 5 |

日誌會同時輸出到終端機與 `logs/<設定檔名>.log`，每一行都有時間戳記。結束時會印出每個設定的統計：讀取筆數 `read`、被 `df_action_map` 篩掉的筆數 `filtered`、因鍵值為空而略過的筆數 `skipped`、寫入筆數 `written`、從圖中刪除的筆數 `deleted`（軟刪除），以及找不到起訖節點的關聯筆數 `unmatched`。

結束代碼：

| 代碼 | 意義 |
| --- | --- |
| `0` | 成功，而且（若有核對）圖資料與來源一致 |
| `1` | 失敗；匯入的 checkpoint 會保留，可以用 `--resume` 繼續。刪除清掃因安全檢查而拒絕執行時，也是這個代碼 |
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
| `undeleted` | 來源中這筆資料符合 `delete_when`，但圖中仍然存在 |
| `graph_total` | 圖中該 Label 或關聯類型的總數，僅供參考，可用來發現來源以外的多餘資料 |

* 以上都以不重複的鍵值計算。同一個鍵值在來源出現多次時，只比對最後一筆，因為匯入時最後寫入的就是那一筆。
* 差異明細寫在 `logs/<設定檔名>.verify.jsonl`，屬性不一致時會列出各欄位的來源值與圖中的值。
* 以 `map_create_mode: create` 建立的節點沒有鍵值，無法逐筆比對，只會回報 `graph_total`。
* 核對需要再讀一次完整的來源，並對 Neo4j 做一次查詢，所需時間約與匯入相當。即使設定了 `incremental`，核對仍會讀取全部資料。

### 增量同步與刪除

資料量大時，每次都全量重跑很花時間，而且來源刪掉的資料不會從圖中消失。以下三個設定可以分開使用，也可以一起使用。

#### 增量更新：`incremental`

```yaml
    incremental:
      column: updated_at   # 資料列變動時會變大的欄位：更新時間，或版本號
      lookback: 300        # 選用，預設 0
```

* 執行開始時先查詢 `MAX(column)` 作為本次的上限，只讀取「上次的水位線 − `lookback`」到上限之間的資料列。成功後把上限存到 `state/<設定檔名>.sync.json`，作為下次的水位線。
* `column` 必須在資料列新增或修改時一定會變大，例如 MySQL 的 `DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`（範例見 [`examples/init.sql`](examples/init.sql)）。這個欄位最好建立索引。
* `lookback` 用來涵蓋「時間戳記較早、但較晚才 commit」的交易：日期與時間欄位以秒為單位，數字欄位則是數值差。重複讀到的資料再 MERGE 一次不會有副作用。
* 因此，值落在「最新值 − `lookback`」之內的資料列，每次執行都會再讀一次。如果整批匯入時所有資料列寫入了同一個時間戳記，在出現更新的變動之前，每次都會重讀這整批資料。
* 時間戳記必須由資料庫在寫入時產生（`ON UPDATE CURRENT_TIMESTAMP`），或由應用程式確實更新。SQLAlchemy 的 `onupdate` 只在透過 SQLAlchemy 更新時才會生效。
* 第一次執行、改了該群組的資料表、條件或 `column`，或使用 `--full` 時，會讀取全部資料。`column` 為 NULL 的資料列只有讀取全部資料時才會讀到。
* 所有群組的上限都在開始寫入前一次決定，而且關聯的上限比節點先決定。因此關聯讀到的資料列，對應的節點資料一定也在同一次執行中讀到，不會因為執行期間新增的資料而找不到起訖節點。
* 中斷後用 `--resume` 接續時，會沿用原本的讀取範圍。`--dry-run` 會讀取水位線，但不會更新。
* 只能用於 `map_create_mode: merge`。

以 `yaml/demo.yaml` 加上 `incremental`（`lookback: 300`）、6 萬筆資料實測：全量匯入 7.1 秒；其中 100 筆變動後的增量執行讀取 105 筆，耗時 0.27 秒。

注意：找不到起訖節點（`unmatched`）或被拒收（`rejected`）的資料列，在增量模式下不會自動重試；要等該資料列再次變動，或用 `--full` 重跑才會處理。這些資料列會反映在結束代碼 `3` 與日誌中。

#### 軟刪除：`delete_when`

```yaml
    delete_when:
      - {attr: is_deleted, value: 1}   # 寫法同 model_conditions；多個條件需全部符合
```

* 符合條件的資料列不會寫入，而是從圖中刪除對應的鍵值：節點用 `DETACH DELETE`（連同它的所有關聯），關聯則只刪除那一條關聯。
* 條件是對 SQL 模型的原始欄位判斷，不需要出現在 formatter 的輸出中。
* 被刪除的資料列不經過 `df_action_map`。同一頁中，同一個鍵值既有一般資料列又有刪除資料列時，以最後一筆為準。
* 搭配 `incremental` 使用時，標記刪除也會更新時間戳記，所以下次增量執行就會處理。
* 核對時，這些資料列預期「不存在」；仍在圖中的會回報為 `undeleted`。

#### 硬刪除：`hard_deletes` 與 `--sync-deletes`

資料列被實際 `DELETE` 掉時，增量讀取不會讀到它。設定 `hard_deletes: true` 代表「這份設定擁有這個 Label（或關聯類型）」：執行時加上 `--sync-deletes`，匯入完成後會讀取來源的所有鍵值，與圖中該 Label 的鍵值比對，刪掉圖中多出來的部分。

* 來源的讀法和匯入完全相同，所以不符合 `model_conditions`、被 `df_action_map` 濾掉、鍵值為空或符合 `delete_when` 的資料列，都視為「不存在」。
* 圖中所有帶有該 Label 與鍵值屬性的節點都在比對範圍內，包括其他程式建立的節點，因此只有在這份設定是該 Label 唯一的資料來源時才能啟用。
* 寫入同一個 Label 的所有設定都必須啟用 `hard_deletes`，而且鍵值相同（關聯類型亦同）；否則設定檢查就會報錯。
* 先清掃關聯類型，再清掃 Label。
* 清掃需要讀取全部的來源鍵值，以及圖中的所有鍵值，花費的時間接近一次全量讀取，適合定期（例如每天一次）執行，不必每次增量同步都執行。

安全機制：以下情況會拒絕刪除，該 Label 不會刪除任何資料，結束代碼為 `1`：

* 來源完全讀不到資料，但圖中有資料（通常是連錯資料庫或條件寫錯）。
* 要刪除的數量超過圖中總數的 50%（用 `--max-delete-ratio` 調整）。

所有刪除（以及拒絕的原因）都記錄在 `logs/<設定檔名>.deletes.jsonl`。正式刪除前可以先用 `mysql2neo4j 設定檔 --dry-run --sync-deletes` 檢查：這時會連線 Neo4j 讀取鍵值，只列出會刪除的資料（`would_delete`），不會寫入或刪除任何資料。

一個常見的排程方式：

```bash
mysql2neo4j sync.yaml                       # 每 5 分鐘：增量同步與軟刪除
mysql2neo4j sync.yaml --sync-deletes        # 每天一次：另外清掃硬刪除
```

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
│   ├── state.py       # 增量同步的水位線
│   ├── sync.py        # 硬刪除清掃（--sync-deletes）
│   ├── retry.py       # 暫時性錯誤重試
│   ├── jsonfile.py    # checkpoint 與水位線檔案的讀寫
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
