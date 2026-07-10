-- 渠道表新增 models 字段，存储该渠道支持的上游模型列表 (JSON 数组)
ALTER TABLE channel ADD COLUMN models TEXT NULL COMMENT '上游模型列表 JSON，如 ["gpt-4o","gpt-4o-mini"]';
