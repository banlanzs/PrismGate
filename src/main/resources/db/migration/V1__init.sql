-- LLM Gateway 初始 schema
-- 五表：channel / model_mapping / app_user / usage_log / model_price

-- 渠道：一个渠道 = 一个上游 API Key + base_url + 上游协议类型
CREATE TABLE channel (
  id              BIGINT       PRIMARY KEY AUTO_INCREMENT,
  name            VARCHAR(128) NOT NULL,
  provider_type   VARCHAR(32)  NOT NULL,              -- OPENAI / ANTHROPIC / GEMINI / DEEPSEEK / QWEN
  protocol        VARCHAR(16)  NOT NULL,              -- 上游协议: OPENAI_CHAT / ANTHROPIC / GEMINI
  base_url        VARCHAR(256) NOT NULL,
  api_key         VARCHAR(256) NOT NULL,              -- TODO: AES 加密存储（后期完善）
  weight          INT          NOT NULL DEFAULT 1,
  priority        INT          NOT NULL DEFAULT 0,
  status          TINYINT      NOT NULL DEFAULT 1,    -- 1=启用 0=禁用 -1=熔断
  fail_count      INT          NOT NULL DEFAULT 0,
  last_check_time DATETIME                          NULL,
  created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 模型映射：抽象 model ID → 渠道 + 上游真实模型名
CREATE TABLE model_mapping (
  id             BIGINT      PRIMARY KEY AUTO_INCREMENT,
  gateway_model  VARCHAR(64) NOT NULL,                -- 对外抽象名，如 gpt-4o-mini
  channel_id     BIGINT      NOT NULL,
  upstream_model VARCHAR(64) NOT NULL,                -- 上游真实名
  enabled        TINYINT     NOT NULL DEFAULT 1,
  UNIQUE KEY uk_gateway (gateway_model, channel_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 网关用户
CREATE TABLE app_user (
  id          BIGINT      PRIMARY KEY AUTO_INCREMENT,
  username    VARCHAR(64) NOT NULL,
  api_key     VARCHAR(64) NOT NULL UNIQUE,
  quota_token BIGINT      NOT NULL DEFAULT 0,
  used_token  BIGINT      NOT NULL DEFAULT 0,
  status      TINYINT     NOT NULL DEFAULT 1,
  created_at  DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 用量记录
CREATE TABLE usage_log (
  id                BIGINT      PRIMARY KEY AUTO_INCREMENT,
  user_id           BIGINT      NOT NULL,
  channel_id        BIGINT      NOT NULL,
  ingress_protocol  VARCHAR(16),                      -- 入口协议
  egress_protocol   VARCHAR(16),                      -- 出口协议
  gateway_model     VARCHAR(64),
  upstream_model    VARCHAR(64),
  prompt_tokens     INT,
  completion_tokens INT,
  total_tokens      INT,
  cost              DECIMAL(10,6),
  latency_ms        INT,
  status            TINYINT,
  created_at        DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  KEY idx_user_time (user_id, created_at),
  KEY idx_channel_time (channel_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 模型价格表
CREATE TABLE model_price (
  id                   BIGINT      PRIMARY KEY AUTO_INCREMENT,
  model_name           VARCHAR(64) NOT NULL UNIQUE,
  input_price_per_1k   DECIMAL(10,6),
  output_price_per_1k  DECIMAL(10,6),
  currency             VARCHAR(8)  DEFAULT 'CNY'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ===== 种子数据（W1 仅供联调，生产请删除）=====

-- 默认网关用户（API Key: sk-gateway-root）
INSERT INTO app_user (username, api_key, quota_token, status) VALUES
  ('root', 'sk-gateway-root', 1000000, 1);

-- 默认渠道：OpenAI 官方（api_key 启动前请改为真实 key）
INSERT INTO channel (name, provider_type, protocol, base_url, api_key, status) VALUES
  ('OpenAI 官方', 'OPENAI', 'OPENAI_CHAT', 'https://api.openai.com/v1', 'sk-CHANGE-ME', 1);

-- 默认模型映射：gpt-4o-mini → OpenAI 官方渠道
INSERT INTO model_mapping (gateway_model, channel_id, upstream_model, enabled) VALUES
  ('gpt-4o-mini', 1, 'gpt-4o-mini', 1);
