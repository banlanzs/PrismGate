-- W10.1: 扩 channel.protocol 长度
-- 新增 OPENAI_RESPONSES 协议 (16 字符) 顶满 VARCHAR(16) 太险, 扩到 32 留余量
ALTER TABLE channel MODIFY protocol VARCHAR(32) NOT NULL;
