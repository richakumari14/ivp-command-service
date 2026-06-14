package com.bux.ivp.command.validation;

/**
 * Outcome of command field validation. A {@code null} {@link #reason()} means the command is valid.
 */
public record ValidationResult(String reason) {

    public static ValidationResult valid() {
        return new ValidationResult(null);
    }

    public static ValidationResult invalid(String reason) {
        return new ValidationResult(reason);
    }

    public boolean isValid() {
        return reason == null;
    }
}
