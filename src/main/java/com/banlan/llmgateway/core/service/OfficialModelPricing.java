package com.banlan.llmgateway.core.service;

import com.banlan.llmgateway.admin.dto.ModelPrice;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * 官方模型定价（美元/百万 Token）。只维护模型原始发布商的公开价格，
 * 与实际使用的第三方渠道无关；更新价格时请同步调整本目录。
 */
public final class OfficialModelPricing {
    private static final BigDecimal MILLION = BigDecimal.valueOf(1_000_000L);

    private static final List<Rule> RULES = List.of(
            rule("deepseek", "DeepSeek", "deepseek-v4-flash", "DeepSeek V4 Flash", "0.14", "0.28", "0.0028", null, "deepseek-v4-flash"),
            rule("deepseek", "DeepSeek", "deepseek-chat", "DeepSeek Chat", "0.14", "0.28", "0.0028", null, "deepseek-chat"),
            rule("deepseek", "DeepSeek", "deepseek-v4-pro", "DeepSeek V4 Pro", "0.435", "0.87", "0.0036", null,
                    "deepseek-v4-pro", "deepseek/deepseek-v4-pro"),
            rule("deepseek", "DeepSeek", "deepseek-reasoner", "DeepSeek Reasoner", "0.14", "0.28", "0.0028", null, "deepseek-reasoner"),
            rule("alibaba", "Alibaba", "qwen3-omni-flash", "Qwen3-Omni Flash", "0.43", "1.66", null, null, "qwen3-omni-flash"),
            rule("alibaba", "Alibaba", "qwen3.6-35b-a3b", "Qwen3.6 35B-A3B", "0.248", "1.485", null, null, "qwen3.6-35b-a3b"),
            rule("alibaba", "Alibaba", "qwen3-coder-flash", "Qwen3 Coder Flash", "0.3", "1.5", null, null, "qwen3-coder-flash"),
            rule("alibaba", "Alibaba", "qwen3.5-122b-a10b", "Qwen3.5 122B-A10B", "0.4", "3.2", null, null, "qwen3.5-122b-a10b"),
            rule("alibaba", "Alibaba", "qwen3-8b", "Qwen3 8B", "0.18", "0.7", null, null, "qwen3-8b"),
            rule("alibaba", "Alibaba", "qwen-vl-max", "Qwen-VL Max", "0.8", "3.2", null, null, "qwen-vl-max"),
            rule("alibaba", "Alibaba", "qwen3-coder-480b-a35b-instruct", "Qwen3-Coder 480B-A35B Instruct", "1.5", "7.5", null, null, "qwen3-coder-480b-a35b-instruct"),
            rule("alibaba", "Alibaba", "qwen2-5-vl-72b-instruct", "Qwen2.5-VL 72B Instruct", "2.8", "8.4", null, null, "qwen2-5-vl-72b-instruct"),
            rule("alibaba", "Alibaba", "qwen-plus-character-ja", "Qwen Plus Character (Japanese)", "0.5", "1.4", null, null, "qwen-plus-character-ja"),
            rule("alibaba", "Alibaba", "qwen2-5-14b-instruct", "Qwen2.5 14B Instruct", "0.35", "1.4", null, null, "qwen2-5-14b-instruct"),
            rule("alibaba", "Alibaba", "qwen3-32b", "Qwen3 32B", "0.7", "2.8", null, null, "qwen3-32b"),
            rule("alibaba", "Alibaba", "qwen3-livetranslate-flash-realtime", "Qwen3-LiveTranslate Flash Realtime", "10", "10", null, null, "qwen3-livetranslate-flash-realtime"),
            rule("alibaba", "Alibaba", "qwen3-vl-plus", "Qwen3-VL Plus", "0.2", "1.6", null, null, "qwen3-vl-plus"),
            rule("alibaba", "Alibaba", "qwen3.6-27b", "Qwen3.6 27B", "0.6", "3.6", null, null, "qwen3.6-27b"),
            rule("alibaba", "Alibaba", "qwen3.6-max-preview", "Qwen3.6 Max Preview", "1.3", "7.8", "0.13", "1.625", "qwen3.6-max-preview"),
            rule("alibaba", "Alibaba", "qwen3-asr-flash", "Qwen3-ASR Flash", "0.035", "0.035", null, null, "qwen3-asr-flash"),
            rule("alibaba", "Alibaba", "qwen3-coder-plus", "Qwen3 Coder Plus", "1", "5", null, null, "qwen3-coder-plus"),
            rule("alibaba", "Alibaba", "qwen2-5-32b-instruct", "Qwen2.5 32B Instruct", "0.7", "2.8", null, null, "qwen2-5-32b-instruct"),
            rule("alibaba", "Alibaba", "qwen3-next-80b-a3b-thinking", "Qwen3-Next 80B-A3B (Thinking)", "0.5", "6", null, null, "qwen3-next-80b-a3b-thinking"),
            rule("alibaba", "Alibaba", "qwen-vl-plus", "Qwen-VL Plus", "0.21", "0.63", null, null, "qwen-vl-plus"),
            rule("alibaba", "Alibaba", "qvq-max", "QVQ Max", "1.2", "4.8", null, null, "qvq-max"),
            rule("alibaba", "Alibaba", "qwen3.5-plus", "Qwen3.5 Plus", "0.4", "2.4", null, null, "qwen3.5-plus"),
            rule("alibaba", "Alibaba", "qwen-max", "Qwen Max", "1.6", "6.4", null, null, "qwen-max"),
            rule("alibaba", "Alibaba", "qwen2-5-72b-instruct", "Qwen2.5 72B Instruct", "1.4", "5.6", null, null, "qwen2-5-72b-instruct"),
            rule("alibaba", "Alibaba", "qwen-mt-turbo", "Qwen-MT Turbo", "0.16", "0.49", null, null, "qwen-mt-turbo"),
            rule("alibaba", "Alibaba", "qwen2-5-omni-7b", "Qwen2.5-Omni 7B", "0.1", "0.4", null, null, "qwen2-5-omni-7b"),
            rule("alibaba", "Alibaba", "qwen3-235b-a22b", "Qwen3 235B-A22B", "0.7", "2.8", null, null, "qwen3-235b-a22b"),
            rule("alibaba", "Alibaba", "qwen-plus", "Qwen Plus", "0.4", "1.2", null, null, "qwen-plus"),
            rule("alibaba", "Alibaba", "qwen3-max", "Qwen3 Max", "1.2", "6", null, null, "qwen3-max"),
            rule("alibaba", "Alibaba", "qwen-omni-turbo", "Qwen-Omni Turbo", "0.07", "0.27", null, null, "qwen-omni-turbo"),
            rule("alibaba", "Alibaba", "qwen3-vl-235b-a22b", "Qwen3-VL 235B-A22B", "0.7", "2.8", null, null, "qwen3-vl-235b-a22b"),
            rule("alibaba", "Alibaba", "qwen3-vl-30b-a3b", "Qwen3-VL 30B-A3B", "0.2", "0.8", null, null, "qwen3-vl-30b-a3b"),
            rule("alibaba", "Alibaba", "qwen3-omni-flash-realtime", "Qwen3-Omni Flash Realtime", "0.52", "1.99", null, null, "qwen3-omni-flash-realtime"),
            rule("alibaba", "Alibaba", "qwen2-5-7b-instruct", "Qwen2.5 7B Instruct", "0.175", "0.7", null, null, "qwen2-5-7b-instruct"),
            rule("alibaba", "Alibaba", "qwen3-coder-30b-a3b-instruct", "Qwen3-Coder 30B-A3B Instruct", "0.45", "2.25", null, null, "qwen3-coder-30b-a3b-instruct"),
            rule("alibaba", "Alibaba", "qwen3.7-plus", "Qwen3.7 Plus", "0.5", "3", "0.05", "0.625", "qwen3.7-plus"),
            rule("alibaba", "Alibaba", "qwen-vl-ocr", "Qwen-VL OCR", "0.72", "0.72", null, null, "qwen-vl-ocr"),
            rule("alibaba", "Alibaba", "qwen3.5-397b-a17b", "Qwen3.5 397B-A17B", "0.6", "3.6", null, null, "qwen3.5-397b-a17b"),
            rule("alibaba", "Alibaba", "qwen3.7-max", "Qwen3.7 Max", "2.5", "7.5", "0.5", "3.125", "qwen3.7-max"),
            rule("alibaba", "Alibaba", "qwen-flash", "Qwen Flash", "0.05", "0.4", null, null, "qwen-flash"),
            rule("alibaba", "Alibaba", "qwen3.5-35b-a3b", "Qwen3.5 35B-A3B", "0.25", "2", null, null, "qwen3.5-35b-a3b"),
            rule("alibaba", "Alibaba", "qwen3.6-flash", "Qwen3.6 Flash", "0.1875", "1.125", null, "0.234375", "qwen3.6-flash"),
            rule("alibaba", "Alibaba", "qwen3.6-plus", "Qwen3.6 Plus", "0.5", "3", "0.05", "0.625", "qwen3.6-plus"),
            rule("alibaba", "Alibaba", "qwen3-14b", "Qwen3 14B", "0.35", "1.4", null, null, "qwen3-14b"),
            rule("alibaba", "Alibaba", "qwq-plus", "QwQ Plus", "0.8", "2.4", null, null, "qwq-plus"),
            rule("alibaba", "Alibaba", "qwen3-next-80b-a3b-instruct", "Qwen3-Next 80B-A3B Instruct", "0.5", "2", null, null, "qwen3-next-80b-a3b-instruct"),
            rule("alibaba", "Alibaba", "qwen-omni-turbo-realtime", "Qwen-Omni Turbo Realtime", "0.27", "1.07", null, null, "qwen-omni-turbo-realtime"),
            rule("alibaba", "Alibaba", "qwen3.5-27b", "Qwen3.5 27B", "0.3", "2.4", null, null, "qwen3.5-27b"),
            rule("alibaba", "Alibaba", "qwen-turbo", "Qwen Turbo", "0.05", "0.2", null, null, "qwen-turbo"),
            rule("alibaba", "Alibaba", "qwen-mt-plus", "Qwen-MT Plus", "2.46", "7.37", null, null, "qwen-mt-plus"),
            rule("alibaba", "Alibaba", "qwen2-5-vl-7b-instruct", "Qwen2.5-VL 7B Instruct", "0.35", "1.05", null, null, "qwen2-5-vl-7b-instruct"),
            rule("moonshotai", "Moonshot AI", "kimi-k2-0905-preview", "Kimi K2 0905", "0.6", "2.5", "0.15", null, "kimi-k2-0905-preview"),
            rule("moonshotai", "Moonshot AI", "kimi-k2.7-code", "Kimi K2.7 Code", "0.95", "4", "0.19", null, "kimi-k2.7-code"),
            rule("moonshotai", "Moonshot AI", "kimi-k2.7-code-highspeed", "Kimi K2.7 Code HighSpeed", "1.9", "8", "0.38", null, "kimi-k2.7-code-highspeed"),
            rule("moonshotai", "Moonshot AI", "kimi-k2-thinking", "Kimi K2 Thinking", "0.6", "2.5", "0.15", null, "kimi-k2-thinking"),
            rule("moonshotai", "Moonshot AI", "kimi-k2.6", "Kimi K2.6", "0.95", "4", "0.16", null, "kimi-k2.6"),
            rule("moonshotai", "Moonshot AI", "kimi-k2-turbo-preview", "Kimi K2 Turbo", "2.4", "10", "0.6", null, "kimi-k2-turbo-preview"),
            rule("moonshotai", "Moonshot AI", "kimi-k2.5", "Kimi K2.5", "0.6", "3", "0.1", null, "kimi-k2.5"),
            rule("moonshotai", "Moonshot AI", "kimi-k2-0711-preview", "Kimi K2 0711", "0.6", "2.5", "0.15", null, "kimi-k2-0711-preview"),
            rule("moonshotai", "Moonshot AI", "kimi-k2-thinking-turbo", "Kimi K2 Thinking Turbo", "1.15", "8", "0.15", null, "kimi-k2-thinking-turbo"),
            rule("kimi-for-coding", "Kimi For Coding", "k2p5", "Kimi K2.5", "0", "0", "0", "0", "k2p5"),
            rule("kimi-for-coding", "Kimi For Coding", "k2p7", "Kimi K2.7 Code", "0", "0", "0", "0", "k2p7"),
            rule("kimi-for-coding", "Kimi For Coding", "kimi-k2-thinking", "Kimi K2 Thinking", "0", "0", "0", "0", "kimi-k2-thinking"),
            rule("kimi-for-coding", "Kimi For Coding", "kimi-for-coding-highspeed", "Kimi For Coding HighSpeed", "0", "0", "0", "0", "kimi-for-coding-highspeed"),
            rule("kimi-for-coding", "Kimi For Coding", "k2p6", "Kimi K2.6", "0", "0", "0", "0", "k2p6"),
            rule("zhipuai", "Zhipu AI", "glm-5.2", "GLM-5.2", "1.4", "4.4", "0.26", "0",
                    "glm-5.2", "z-ai/glm-5.2"),
            rule("zhipuai", "Zhipu AI", "glm-5v-turbo", "GLM-5V-Turbo", "5", "22", "1.2", "0", "glm-5v-turbo"),
            rule("zhipuai", "Zhipu AI", "glm-5", "GLM-5", "1", "3.2", "0.2", "0", "glm-5"),
            rule("zhipuai", "Zhipu AI", "glm-5.1", "GLM-5.1", "1.4", "4.4", "0.26", "0", "glm-5.1"),
            rule("zhipuai", "Zhipu AI", "glm-4.6", "GLM-4.6", "0.6", "2.2", "0.11", "0", "glm-4.6"),
            rule("zhipuai", "Zhipu AI", "glm-4.7-flash", "GLM-4.7-Flash", "0", "0", "0", "0", "glm-4.7-flash"),
            rule("zhipuai", "Zhipu AI", "glm-4.5v", "GLM-4.5V", "0.6", "1.8", null, null, "glm-4.5v"),
            rule("zhipuai", "Zhipu AI", "glm-4.6v", "GLM-4.6V", "0.3", "0.9", null, null, "glm-4.6v"),
            rule("zhipuai", "Zhipu AI", "glm-4.5-flash", "GLM-4.5-Flash", "0", "0", "0", "0", "glm-4.5-flash"),
            rule("zhipuai", "Zhipu AI", "glm-4.5-air", "GLM-4.5-Air", "0.2", "1.1", "0.03", "0", "glm-4.5-air"),
            rule("zhipuai", "Zhipu AI", "glm-4.7-flashx", "GLM-4.7-FlashX", "0.07", "0.4", "0.01", "0", "glm-4.7-flashx"),
            rule("zhipuai", "Zhipu AI", "glm-4.5", "GLM-4.5", "0.6", "2.2", "0.11", "0", "glm-4.5"),
            rule("zhipuai", "Zhipu AI", "glm-4.7", "GLM-4.7", "0.6", "2.2", "0.11", "0", "glm-4.7"),
            rule("xiaomi", "Xiaomi", "mimo-v2.5-pro", "MiMo-V2.5-Pro", "0.435", "0.87", "0.0036", null, "mimo-v2.5-pro"),
            rule("xiaomi", "Xiaomi", "mimo-v2-flash", "MiMo-V2-Flash", "0.14", "0.28", "0.0028", null, "mimo-v2-flash"),
            rule("xiaomi", "Xiaomi", "mimo-v2.5", "MiMo-V2.5", "0.14", "0.28", "0.0028", null, "mimo-v2.5"),
            rule("xiaomi", "Xiaomi", "mimo-v2.5-free", "MiMo-V2.5 Free", "0", "0", "0", null, "mimo-v2.5-free"),
            rule("xiaomi", "Xiaomi", "mimo-v2.5-pro-ultraspeed", "MiMo-V2.5-Pro-UltraSpeed", "1.305", "2.61", "0.0108", null, "mimo-v2.5-pro-ultraspeed"),
            rule("xiaomi", "Xiaomi", "mimo-v2-pro", "MiMo-V2-Pro", "0.435", "0.87", "0.0036", null, "mimo-v2-pro"),
            rule("xiaomi", "Xiaomi", "mimo-v2-omni", "MiMo-V2-Omni", "0.14", "0.28", "0.0028", null, "mimo-v2-omni"),
            rule("tencent-tokenhub", "Tencent TokenHub", "hy3", "Hy3", "0", "0", "0", "0", "hy3"),
            rule("tencent-tokenhub", "Tencent TokenHub", "hy3-preview", "Hy3 preview", "0", "0", "0", "0", "hy3-preview"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M2.5-highspeed", "MiniMax-M2.5-highspeed", "0.6", "2.4", "0.06", "0.375", "MiniMax-M2.5-highspeed"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M2.5", "MiniMax-M2.5", "0.3", "1.2", "0.03", "0.375", "MiniMax-M2.5"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M2.7", "MiniMax-M2.7", "0.3", "1.2", "0.06", "0.375", "MiniMax-M2.7"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M2.1", "MiniMax-M2.1", "0.3", "1.2", null, null, "MiniMax-M2.1"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M2", "MiniMax-M2", "0.3", "1.2", null, null, "MiniMax-M2"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M3", "MiniMax-M3", "0.3", "1.2", "0.06", null,
                    "MiniMax-M3", "minimax-m3", "minimax/minimax-m3"),
            rule("minimax", "MiniMax (minimax.io)", "MiniMax-M2.7-highspeed", "MiniMax-M2.7-highspeed", "0.6", "2.4", "0.06", "0.375", "MiniMax-M2.7-highspeed"),
            rule("openai", "OpenAI", "gpt-5-codex", "GPT-5-Codex", "1.25", "10", "0.125", null, "gpt-5-codex"),
            rule("openai", "OpenAI", "gpt-5.5-pro", "GPT-5.5 Pro", "30", "180", null, null, "gpt-5.5-pro"),
            rule("openai", "OpenAI", "o3", "o3", "2", "8", "0.5", null, "o3"),
            rule("openai", "OpenAI", "gpt-5.4", "GPT-5.4", "2.5", "15", "0.25", null, "gpt-5.4"),
            rule("openai", "OpenAI", "o4-mini-deep-research", "o4-mini-deep-research", "2", "8", "0.5", null, "o4-mini-deep-research"),
            rule("openai", "OpenAI", "gpt-5.4-pro", "GPT-5.4 Pro", "30", "180", null, null, "gpt-5.4-pro"),
            rule("openai", "OpenAI", "gpt-4.1-mini", "GPT-4.1 mini", "0.4", "1.6", "0.1", null, "gpt-4.1-mini"),
            rule("openai", "OpenAI", "gpt-realtime-2.1", "GPT-Realtime-2.1", "4", "24", "0.4", null, "gpt-realtime-2.1"),
            rule("openai", "OpenAI", "gpt-5.3-chat-latest", "GPT-5.3 Chat (latest)", "1.75", "14", "0.175", null, "gpt-5.3-chat-latest"),
            rule("openai", "OpenAI", "o1", "o1", "15", "60", "7.5", null, "o1"),
            rule("openai", "OpenAI", "gpt-5-mini", "GPT-5 Mini", "0.25", "2", "0.025", null, "gpt-5-mini"),
            rule("openai", "OpenAI", "gpt-5.3-codex-spark", "GPT-5.3 Codex Spark", "1.75", "14", "0.175", null, "gpt-5.3-codex-spark"),
            rule("openai", "OpenAI", "gpt-5.4-mini", "GPT-5.4 mini", "0.75", "4.5", "0.075", null, "gpt-5.4-mini"),
            rule("openai", "OpenAI", "o1-pro", "o1-pro", "150", "600", null, null, "o1-pro"),
            rule("openai", "OpenAI", "gpt-5.6-terra", "GPT-5.6 Terra", "2.5", "15", "0.25", "3.125", "gpt-5.6-terra"),
            rule("openai", "OpenAI", "gpt-5.3-codex", "GPT-5.3 Codex", "1.75", "14", "0.175", null, "gpt-5.3-codex"),
            rule("openai", "OpenAI", "gpt-5.1-codex-max", "GPT-5.1 Codex Max", "1.25", "10", "0.125", null, "gpt-5.1-codex-max"),
            rule("openai", "OpenAI", "gpt-5.1-chat-latest", "GPT-5.1 Chat", "1.25", "10", "0.125", null, "gpt-5.1-chat-latest"),
            rule("openai", "OpenAI", "o3-mini", "o3-mini", "1.1", "4.4", "0.55", null, "o3-mini"),
            rule("openai", "OpenAI", "gpt-5.1-codex", "GPT-5.1 Codex", "1.25", "10", "0.125", null, "gpt-5.1-codex"),
            rule("openai", "OpenAI", "gpt-4", "GPT-4", "30", "60", null, null, "gpt-4"),
            rule("openai", "OpenAI", "gpt-5.4-nano", "GPT-5.4 nano", "0.2", "1.25", "0.02", null, "gpt-5.4-nano"),
            rule("openai", "OpenAI", "gpt-4.1", "GPT-4.1", "2", "8", "0.5", null, "gpt-4.1"),
            rule("openai", "OpenAI", "gpt-4o-2024-05-13", "GPT-4o (2024-05-13)", "5", "15", null, null, "gpt-4o-2024-05-13"),
            rule("openai", "OpenAI", "gpt-4o-2024-11-20", "GPT-4o (2024-11-20)", "2.5", "10", "1.25", null, "gpt-4o-2024-11-20"),
            rule("openai", "OpenAI", "gpt-3.5-turbo", "GPT-3.5-turbo", "0.5", "1.5", "0", null, "gpt-3.5-turbo"),
            rule("openai", "OpenAI", "gpt-4.1-nano", "GPT-4.1 nano", "0.1", "0.4", "0.025", null, "gpt-4.1-nano"),
            rule("openai", "OpenAI", "gpt-5.2-codex", "GPT-5.2 Codex", "1.75", "14", "0.175", null, "gpt-5.2-codex"),
            rule("openai", "OpenAI", "text-embedding-3-large", "text-embedding-3-large", "0.13", "0", null, null, "text-embedding-3-large"),
            rule("openai", "OpenAI", "gpt-5.1-codex-mini", "GPT-5.1 Codex mini", "0.25", "2", "0.025", null, "gpt-5.1-codex-mini"),
            rule("openai", "OpenAI", "gpt-5.2-chat-latest", "GPT-5.2 Chat", "1.75", "14", "0.175", null, "gpt-5.2-chat-latest"),
            rule("openai", "OpenAI", "gpt-5", "GPT-5", "1.25", "10", "0.125", null, "gpt-5"),
            rule("openai", "OpenAI", "gpt-5-chat-latest", "GPT-5 Chat (latest)", "1.25", "10", "0.125", null, "gpt-5-chat-latest"),
            rule("openai", "OpenAI", "text-embedding-ada-002", "text-embedding-ada-002", "0.1", "0", null, null, "text-embedding-ada-002"),
            rule("openai", "OpenAI", "text-embedding-3-small", "text-embedding-3-small", "0.02", "0", null, null, "text-embedding-3-small"),
            rule("openai", "OpenAI", "gpt-4o-mini", "GPT-4o mini", "0.15", "0.6", "0.075", null, "gpt-4o-mini"),
            rule("openai", "OpenAI", "gpt-5.1", "GPT-5.1", "1.25", "10", "0.125", null, "gpt-5.1"),
            rule("openai", "OpenAI", "gpt-5.6", "GPT-5.6", "5", "30", "0.5", "6.25", "gpt-5.6"),
            rule("openai", "OpenAI", "o3-deep-research", "o3-deep-research", "10", "40", "2.5", null, "o3-deep-research"),
            rule("openai", "OpenAI", "gpt-4o-2024-08-06", "GPT-4o (2024-08-06)", "2.5", "10", "1.25", null, "gpt-4o-2024-08-06"),
            rule("openai", "OpenAI", "gpt-5-nano", "GPT-5 Nano", "0.05", "0.4", "0.005", null, "gpt-5-nano"),
            rule("openai", "OpenAI", "o4-mini", "o4-mini", "1.1", "4.4", "0.275", null, "o4-mini"),
            rule("openai", "OpenAI", "gpt-4-turbo", "GPT-4 Turbo", "10", "30", null, null, "gpt-4-turbo"),
            rule("openai", "OpenAI", "gpt-5.2", "GPT-5.2", "1.75", "14", "0.175", null, "gpt-5.2"),
            rule("openai", "OpenAI", "gpt-4o", "GPT-4o", "2.5", "10", "1.25", null, "gpt-4o"),
            rule("openai", "OpenAI", "gpt-5.6-luna", "GPT-5.6 Luna", "1", "6", "0.1", "1.25", "gpt-5.6-luna"),
            rule("openai", "OpenAI", "gpt-5-pro", "GPT-5 Pro", "15", "120", null, null, "gpt-5-pro"),
            rule("openai", "OpenAI", "gpt-5.2-pro", "GPT-5.2 Pro", "21", "168", null, null, "gpt-5.2-pro"),
            rule("openai", "OpenAI", "gpt-5.6-sol", "GPT-5.6 Sol", "5", "30", "0.5", "6.25", "gpt-5.6-sol"),
            rule("openai", "OpenAI", "o3-pro", "o3-pro", "20", "80", null, null, "o3-pro"),
            rule("openai", "OpenAI", "gpt-5.5", "GPT-5.5", "5", "30", "0.5", null, "gpt-5.5"),
            rule("openai", "OpenAI", "gpt-image-2", "gpt-image-2", "5", "30", "1.25", null, "gpt-image-2"),
            rule("anthropic", "Anthropic", "claude-opus-4-8", "Claude Opus 4.8", "5", "25", "0.5", "6.25", "claude-opus-4-8"),
            rule("anthropic", "Anthropic", "claude-opus-4-1", "Claude Opus 4.1 (latest)", "15", "75", "1.5", "18.75", "claude-opus-4-1"),
            rule("anthropic", "Anthropic", "claude-sonnet-4-6", "Claude Sonnet 4.6", "3", "15", "0.3", "3.75", "claude-sonnet-4-6"),
            rule("anthropic", "Anthropic", "claude-opus-4-1-20250805", "Claude Opus 4.1", "15", "75", "1.5", "18.75", "claude-opus-4-1-20250805"),
            rule("anthropic", "Anthropic", "claude-haiku-4-5", "Claude Haiku 4.5 (latest)", "1", "5", "0.1", "1.25", "claude-haiku-4-5"),
            rule("anthropic", "Anthropic", "claude-opus-4-5-20251101", "Claude Opus 4.5", "5", "25", "0.5", "6.25", "claude-opus-4-5-20251101"),
            rule("anthropic", "Anthropic", "claude-sonnet-4-5-20250929", "Claude Sonnet 4.5", "3", "15", "0.3", "3.75", "claude-sonnet-4-5-20250929"),
            rule("anthropic", "Anthropic", "claude-fable-5", "Claude Fable 5", "10", "50", "1", "12.5",
                    "claude-fable-5", "claude-fable-5-dd-5.4-korg"),
            rule("anthropic", "Anthropic", "claude-sonnet-5", "Claude Sonnet 5", "2", "10", "0.2", "2.5", "claude-sonnet-5"),
            rule("anthropic", "Anthropic", "claude-haiku-4-5-20251001", "Claude Haiku 4.5", "1", "5", "0.1", "1.25", "claude-haiku-4-5-20251001"),
            rule("anthropic", "Anthropic", "claude-opus-4-5", "Claude Opus 4.5 (latest)", "5", "25", "0.5", "6.25", "claude-opus-4-5"),
            rule("anthropic", "Anthropic", "claude-opus-4-7", "Claude Opus 4.7", "5", "25", "0.5", "6.25", "claude-opus-4-7"),
            rule("anthropic", "Anthropic", "claude-opus-4-6", "Claude Opus 4.6", "5", "25", "0.5", "6.25",
                    "claude-opus-4-6", "claude-opus-4-6-thinking"),
            rule("anthropic", "Anthropic", "claude-3-5-sonnet", "Claude 3.5 Sonnet", "3", "15", "0.3", "3.75",
                    "claude-3-5-sonnet", "claude-3.5-sonnet"),
            rule("anthropic", "Anthropic", "claude-sonnet-4-5", "Claude Sonnet 4.5 (latest)", "3", "15", "0.3", "3.75", "claude-sonnet-4-5"),
            rule("google", "Google", "gemini-2.5-flash-image", "Nano Banana", "0.3", "30", "0.075", null, "gemini-2.5-flash-image"),
            rule("google", "Google", "gemini-2.5-flash-preview-tts", "Gemini 2.5 Flash Preview TTS", "0.5", "10", null, null, "gemini-2.5-flash-preview-tts"),
            rule("google", "Google", "gemini-3.1-flash-lite", "Gemini 3.1 Flash Lite", "0.25", "1.5", "0.025", null, "gemini-3.1-flash-lite"),
            rule("google", "Google", "gemini-3.5-flash", "Gemini 3.5 Flash", "1.5", "9", "0.15", null, "gemini-3.5-flash"),
            rule("google", "Google", "gemini-2.0-flash", "Gemini 2.0 Flash", "0.1", "0.4", "0.025", null, "gemini-2.0-flash"),
            rule("google", "Google", "gemini-3-pro-preview", "Gemini 3 Pro Preview", "2", "12", "0.2", null, "gemini-3-pro-preview"),
            rule("google", "Google", "gemini-3.1-flash-lite-preview", "Gemini 3.1 Flash Lite Preview", "0.25", "1.5", "0.025", null, "gemini-3.1-flash-lite-preview"),
            rule("google", "Google", "gemini-3-pro-image-preview", "Nano Banana Pro", "2", "120", null, null, "gemini-3-pro-image-preview"),
            rule("google", "Google", "gemini-embedding-001", "Gemini Embedding 001", "0.15", "0", null, null, "gemini-embedding-001"),
            rule("google", "Google", "gemini-2.0-flash-lite", "Gemini 2.0 Flash-Lite", "0.075", "0.3", null, null, "gemini-2.0-flash-lite"),
            rule("google", "Google", "gemini-2.5-pro-preview-tts", "Gemini 2.5 Pro Preview TTS", "1", "20", null, null, "gemini-2.5-pro-preview-tts"),
            rule("google", "Google", "gemini-2.5-flash-lite", "Gemini 2.5 Flash-Lite", "0.1", "0.4", "0.01", null, "gemini-2.5-flash-lite"),
            rule("google", "Google", "gemini-2.5-pro", "Gemini 2.5 Pro", "1.25", "10", "0.125", null, "gemini-2.5-pro"),
            rule("google", "Google", "gemini-omni-flash-preview", "Gemini Omni Flash Preview", "1.5", "17.5", null, null, "gemini-omni-flash-preview"),
            rule("google", "Google", "gemini-3.1-flash-image-preview", "Nano Banana 2", "0.5", "60", null, null, "gemini-3.1-flash-image-preview"),
            rule("google", "Google", "gemini-3-flash-preview", "Gemini 3 Flash Preview", "0.5", "3", "0.05", null, "gemini-3-flash-preview"),
            rule("google", "Google", "gemini-3.1-pro-preview-customtools", "Gemini 3.1 Pro Preview Custom Tools", "2", "12", "0.2", null, "gemini-3.1-pro-preview-customtools"),
            rule("google", "Google", "gemini-flash-latest", "Gemini Flash Latest", "1.5", "9", "0.15", null, "gemini-flash-latest"),
            rule("google", "Google", "gemini-2.5-flash", "Gemini 2.5 Flash", "0.3", "2.5", "0.03", null, "gemini-2.5-flash"),
            rule("google", "Google", "gemini-flash-lite-latest", "Gemini Flash-Lite Latest", "0.25", "1.5", "0.025", null, "gemini-flash-lite-latest"),
            rule("google", "Google", "gemini-3.1-pro-preview", "Gemini 3.1 Pro Preview", "2", "12", "0.2", null, "gemini-3.1-pro-preview"),
            rule("xai", "xAI", "grok-4.20-0309-reasoning", "Grok 4.20 (Reasoning)", "1.25", "2.5", "0.2", null, "grok-4.20-0309-reasoning"),
            rule("xai", "xAI", "grok-build-0.1", "Grok Build 0.1", "1", "2", "0.2", null, "grok-build-0.1"),
            rule("xai", "xAI", "grok-4.3", "Grok 4.3", "1.25", "2.5", "0.2", null, "grok-4.3"),
            rule("xai", "xAI", "grok-4.3-fast", "Grok 4.3 Fast", "1.25", "2.5", "0.2", null, "grok-4.3-fast"),
            rule("xai", "xAI", "grok-4.20-0309-non-reasoning", "Grok 4.20 (Non-Reasoning)", "1.25", "2.5", "0.2", null, "grok-4.20-0309-non-reasoning"),
            rule("xai", "xAI", "grok-4.5", "Grok 4.5", "2", "6", "0.5", null, "grok-4.5"),
            rule("xai", "xAI", "grok-4.20-multi-agent-0309", "Grok 4.20 Multi-Agent", "1.25", "2.5", "0.2", null, "grok-4.20-multi-agent-0309"),
            rule("longcat", "LongCat", "LongCat-2.0", "LongCat-2.0", "0.75", "2.95", "0.015", null, "longcat-2.0"),
            rule("mistral", "Mistral AI", "mistral-large", "Mistral Large", "2", "6", null, null, "mistral-large")
    );

    private OfficialModelPricing() {
    }

    public static List<ModelPrice> catalog() {
        return RULES.stream().map(Rule::price).toList();
    }

    public static Optional<ModelPrice> find(String model) {
        if (model == null || model.isBlank()) return Optional.empty();
        String normalized = normalizeModelId(model);
        Optional<ModelPrice> hit = RULES.stream().filter(rule -> rule.matches(normalized)).map(Rule::price).findFirst();
        if (hit.isPresent()) return hit;
        // openrouter / 中转站常见 "vendor/model" 前缀
        int slash = normalized.lastIndexOf('/');
        if (slash >= 0 && slash < normalized.length() - 1) {
            String bare = normalized.substring(slash + 1);
            return RULES.stream().filter(rule -> rule.matches(bare)).map(Rule::price).findFirst();
        }
        return Optional.empty();
    }

    /** 原始上游模型优先；仅在上游未记录时回退到网关对外模型名。 */
    public static BigDecimal calculate(String gatewayModel, String upstreamModel, Long promptTokens,
                                       Long completionTokens, Long cacheReadTokens, Long cacheWriteTokens) {
        String model = upstreamModel != null && !upstreamModel.isBlank() ? upstreamModel : gatewayModel;
        BigDecimal cost = calculate(model, promptTokens, completionTokens, cacheReadTokens, cacheWriteTokens);
        if (cost != null) return cost;
        // 上游名未命中时再试 gateway 对外名（常见：upstream 带 vendor/ 前缀或别名）
        if (gatewayModel != null && !gatewayModel.isBlank()
                && (upstreamModel == null || !gatewayModel.equalsIgnoreCase(upstreamModel))) {
            return calculate(gatewayModel, promptTokens, completionTokens, cacheReadTokens, cacheWriteTokens);
        }
        return null;
    }
    public static BigDecimal calculate(String model, Long promptTokens, Long completionTokens,
                                       Long cacheReadTokens, Long cacheWriteTokens) {
        // 无任何 token 字段 → 无法计费（透传/流式未解析 usage 时常见，不是缺价）
        if (promptTokens == null && completionTokens == null && cacheReadTokens == null && cacheWriteTokens == null) {
            return null;
        }
        ModelPrice price = find(model).orElse(null);
        if (price == null) return null;
        long prompt = nonNegative(promptTokens);
        long output = nonNegative(completionTokens);
        long cacheRead = price.cacheRead() == null ? 0 : Math.min(prompt, nonNegative(cacheReadTokens));
        long cacheWrite = price.cacheWrite() == null ? 0 : Math.min(prompt - cacheRead, nonNegative(cacheWriteTokens));
        long standardInput = prompt - cacheRead - cacheWrite;
        BigDecimal total = multiply(price.input(), standardInput)
                .add(multiply(price.output(), output))
                .add(multiply(price.cacheRead(), cacheRead))
                .add(multiply(price.cacheWrite(), cacheWrite));
        return total.setScale(9, RoundingMode.HALF_UP);
    }

    private static Rule rule(String providerId, String providerName, String modelId, String modelName,
                             String input, String output, String cacheRead, String cacheWrite, String... aliases) {
        ModelPrice price = new ModelPrice(providerId, providerName, modelId, modelName,
                decimal(input), decimal(output), decimal(cacheRead), decimal(cacheWrite), null);
        return new Rule(price, List.of(aliases).stream().map(alias -> alias.toLowerCase(Locale.ROOT)).toList());
    }

    private static BigDecimal multiply(Double price, long tokens) {
        return price == null || tokens == 0 ? BigDecimal.ZERO
                : BigDecimal.valueOf(price).multiply(BigDecimal.valueOf(tokens)).divide(MILLION, 12, RoundingMode.HALF_UP);
    }

    private static Double decimal(String value) {
        return value == null ? null : Double.valueOf(value);
    }

    private static long nonNegative(Long value) {
        return value == null ? 0 : Math.max(0, value);
    }

    static String normalizeModelId(String model) {
        return model.trim().toLowerCase(Locale.ROOT);
    }

    private record Rule(ModelPrice price, List<String> aliases) {
        boolean matches(String model) {
            return aliases.stream().anyMatch(alias -> model.equals(alias) || (alias.endsWith("-") && model.startsWith(alias)));
        }
    }
}
