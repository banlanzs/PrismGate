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
            rule("openai", "OpenAI", "gpt-5.4", "GPT-5.4", "2.5", "15", "0.25", null, "gpt-5.4"),
            rule("openai", "OpenAI", "gpt-5", "GPT-5", "1.25", "10", "0.125", null, "gpt-5", "gpt-5-chat-latest", "gpt-5.1"),
            rule("openai", "OpenAI", "gpt-5-mini", "GPT-5 mini", "0.25", "2", "0.025", null, "gpt-5-mini", "gpt-5.1-codex-mini"),
            rule("openai", "OpenAI", "gpt-5-nano", "GPT-5 nano", "0.05", "0.4", "0.005", null, "gpt-5-nano"),
            rule("openai", "OpenAI", "gpt-4.1", "GPT-4.1", "2", "8", "0.5", null, "gpt-4.1"),
            rule("openai", "OpenAI", "gpt-4.1-mini", "GPT-4.1 mini", "0.4", "1.6", "0.1", null, "gpt-4.1-mini"),
            rule("openai", "OpenAI", "gpt-4.1-nano", "GPT-4.1 nano", "0.1", "0.4", "0.025", null, "gpt-4.1-nano"),
            rule("openai", "OpenAI", "gpt-4o", "GPT-4o", "2.5", "10", "1.25", null, "gpt-4o"),
            rule("openai", "OpenAI", "gpt-4o-mini", "GPT-4o mini", "0.15", "0.6", "0.075", null, "gpt-4o-mini"),
            rule("openai", "OpenAI", "o3", "o3", "2", "8", "0.5", null, "o3"),
            rule("openai", "OpenAI", "o4-mini", "o4-mini", "1.1", "4.4", "0.275", null, "o4-mini"),
            rule("openai", "OpenAI", "gpt-3.5-turbo", "GPT-3.5 Turbo", "0.5", "1.5", "0", null, "gpt-3.5-turbo"),
            rule("anthropic", "Anthropic", "claude-opus-4-1", "Claude Opus 4.1", "15", "75", "1.5", null, "claude-opus-4-1"),
            rule("anthropic", "Anthropic", "claude-opus-4", "Claude Opus 4", "15", "75", "1.5", null, "claude-opus-4"),
            rule("anthropic", "Anthropic", "claude-sonnet-4", "Claude Sonnet 4", "3", "15", "0.3", null, "claude-sonnet-4", "claude-sonnet-4-"),
            rule("anthropic", "Anthropic", "claude-3-7-sonnet", "Claude 3.7 Sonnet", "3", "15", "0.3", null, "claude-3-7-sonnet"),
            rule("anthropic", "Anthropic", "claude-3-5-sonnet", "Claude 3.5 Sonnet", "3", "15", "0.3", null, "claude-3-5-sonnet"),
            rule("anthropic", "Anthropic", "claude-3-5-haiku", "Claude 3.5 Haiku", "0.8", "4", "0.08", null, "claude-3-5-haiku"),
            rule("google", "Google", "gemini-2.5-pro", "Gemini 2.5 Pro", "1.25", "10", "0.3125", null, "gemini-2.5-pro"),
            rule("google", "Google", "gemini-2.5-flash", "Gemini 2.5 Flash", "0.3", "2.5", "0.03", null, "gemini-2.5-flash"),
            rule("google", "Google", "gemini-2.0-flash", "Gemini 2.0 Flash", "0.1", "0.4", "0.025", null, "gemini-2.0-flash"),
            rule("longcat", "LongCat", "LongCat-2.0", "LongCat-2.0", "0.75", "2.95", "0.015", null, "longcat-2.0"),
            rule("xiaomi", "小米", "mimo-v2.5-pro", "MiMo V2.5 Pro", "0.435", "0.87", "0.0036", null, "mimo-v2.5-pro"),
            rule("xiaomi", "小米", "mimo-v2.5", "MiMo V2.5", "0.14", "0.28", "0.0028", null, "mimo-v2.5"),
            rule("anthropic", "Anthropic", "claude-opus-4-8", "Claude Opus 4.8", "5", "25", "0.5", "6.25", "claude-opus-4-8"),
            rule("anthropic", "Anthropic", "claude-haiku-4-5-20251001", "Claude Haiku 4.5", "1", "5", "0.1", "1.25", "claude-haiku-4-5-20251001"),
            rule("google", "Google", "gemini-3.5-flash", "Gemini 3.5 Flash", "1.5", "9", "0.15", null, "gemini-3.5-flash"),
            rule("deepseek", "DeepSeek", "deepseek-chat", "DeepSeek Chat", "0.14", "0.28", "0.0028", null, "deepseek-chat", "deepseek-v4-flash"),
            rule("deepseek", "DeepSeek", "deepseek-reasoner", "DeepSeek Reasoner", "0.14", "0.28", "0.0028", null, "deepseek-reasoner"),
            rule("deepseek", "DeepSeek", "deepseek-v4-pro", "DeepSeek V4 Pro", "0.435", "0.87", "0.003625", null, "deepseek-v4-pro"),
            rule("qwen", "阿里云百炼", "qwen-max", "Qwen Max", "1.6", "6.4", null, null, "qwen-max"),
            rule("mistral", "Mistral AI", "mistral-large", "Mistral Large", "2", "6", null, null, "mistral-large"),
            rule("xai", "xAI", "grok-4", "Grok 4", "3", "15", null, null, "grok-4")
    );

    private OfficialModelPricing() {
    }

    public static List<ModelPrice> catalog() {
        return RULES.stream().map(Rule::price).toList();
    }

    public static Optional<ModelPrice> find(String model) {
        if (model == null || model.isBlank()) return Optional.empty();
        String normalized = model.trim().toLowerCase(Locale.ROOT);
        return RULES.stream().filter(rule -> rule.matches(normalized)).map(Rule::price).findFirst();
    }

    /** 原始上游模型优先；仅在上游未记录时回退到网关对外模型名。 */
    public static BigDecimal calculate(String gatewayModel, String upstreamModel, Long promptTokens,
                                       Long completionTokens, Long cacheReadTokens, Long cacheWriteTokens) {
        String model = upstreamModel != null && !upstreamModel.isBlank() ? upstreamModel : gatewayModel;
        return calculate(model, promptTokens, completionTokens, cacheReadTokens, cacheWriteTokens);
    }
    public static BigDecimal calculate(String model, Long promptTokens, Long completionTokens,
                                       Long cacheReadTokens, Long cacheWriteTokens) {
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
        return new Rule(price, List.of(aliases));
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

    private record Rule(ModelPrice price, List<String> aliases) {
        boolean matches(String model) {
            return aliases.stream().anyMatch(alias -> model.equals(alias) || (alias.endsWith("-") && model.startsWith(alias)));
        }
    }
}
