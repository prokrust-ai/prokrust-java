package ai.prokrust.sdk.model;

import java.util.HashSet;
import java.util.List;

/** Generated constructors use these checks before any transport or credential access. */
final class Checks {
    private Checks() {}

    static void require(boolean valid, String field) {
        if (!valid) throw new IllegalArgumentException("Invalid " + field);
    }

    static void present(Object value, String field) {
        if (value == null) throw new IllegalArgumentException("Missing " + field);
    }

    static void text(String value, int min, int max, String pattern, String field) {
        size(value.codePointCount(0, value.length()), min, max, field);
        require((min == 0 || !value.isBlank()) && (pattern == null || value.matches(pattern)), field);
    }

    static void number(Number value, long min, long max, String field) {
        double n = value.doubleValue();
        require(Double.isFinite(n) && min <= n && n <= max && Math.abs(n) <= 9_007_199_254_740_991L, field);
    }

    static void seed(String value, String field) {
        require(value.matches("0|[1-9][0-9]*"), field);
    }

    static void size(int count, int min, int max, String field) {
        require(min <= count && count <= max, field);
    }

    static void unique(List<?> values, String field) {
        require(new HashSet<>(values).size() == values.size(), field);
    }

    static void one(String field, boolean... choices) {
        int count = 0;
        for (boolean choice : choices) if (choice) count++;
        require(count == 1, field + " (select exactly one option)");
    }
}
