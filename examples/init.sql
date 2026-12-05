-- Demo data for yaml/demo.yaml (loaded by docker-compose.yml).
CREATE TABLE IF NOT EXISTS demo_user (
    id INT AUTO_INCREMENT PRIMARY KEY,
    full_name VARCHAR(64),
    age INT,
    id_code VARCHAR(32),
    name VARCHAR(64),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    -- incremental sync reads rows by updated_at; is_deleted marks soft deletes
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    INDEX idx_demo_user_updated_at (updated_at)
) DEFAULT CHARSET = utf8mb4;

INSERT INTO demo_user (full_name, age, id_code, name) VALUES
    ('王小明', 30, 'C001', '小明'),
    ('李美麗', 25, 'C002', '美麗'),
    ('陳大文', 41, 'C003', '大文'),
    ('陳大文', 42, 'C003', '大文'),
    (NULL, 33, 'C004', '無名'),
    ('林志強', NULL, 'C005', NULL);
