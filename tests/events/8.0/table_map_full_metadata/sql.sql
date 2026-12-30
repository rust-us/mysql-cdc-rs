-- Generated on MySQL 8.0.39 with:
--   binlog_row_metadata=FULL, binlog_checksum=CRC32, binlog_format=ROW, binlog_row_image=FULL
DROP DATABASE IF EXISTS full_meta;
CREATE DATABASE full_meta;
USE full_meta;
CREATE TABLE t_full (
  c_varchar VARCHAR(64) NOT NULL,
  id BIGINT UNSIGNED NOT NULL,
  c_char CHAR(10) CHARACTER SET latin1 DEFAULT NULL,
  c_enum ENUM('red','green','blue') NOT NULL,
  c_set SET('a','b','c') DEFAULT NULL,
  c_bit BIT(12) NOT NULL,
  c_geo POINT NOT NULL,
  c_int INT NOT NULL,
  c_dec DECIMAL(10,2) DEFAULT NULL,
  c_text TEXT,
  code VARCHAR(32) CHARACTER SET utf8mb4 NOT NULL,
  PRIMARY KEY (id, code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
INSERT INTO t_full VALUES ('hello', 42, 'latin', 'green', 'a,c', b'101000000001', ST_GeomFromText('POINT(1 2)'), -7, 12.34, 'text value', 'pk1');
UPDATE t_full SET c_dec=56.78, c_int=8 WHERE id=42;
