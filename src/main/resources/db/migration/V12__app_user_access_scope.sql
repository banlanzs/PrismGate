ALTER TABLE app_user ADD COLUMN allowed_channel_ids TEXT NULL COMMENT '允许调用的渠道 ID JSON 数组，NULL 表示不限制', ADD COLUMN allowed_models TEXT NULL COMMENT '允许调用的对外模型 JSON 数组，NULL 表示不限制';
