package training.module01;

import java.util.List;
import java.util.Random;

/** Generates realistic, repetitive coffee-shop order JSON. Deterministic for a given seed. */
public final class OrderPayloads {

    private static final String[] STORES = {"AMS-CENTRAL", "UTR-DOM", "RTM-MARKT", "EIN-STRIJP"};
    private static final String[] ITEMS = {"Espresso", "Flat White", "Cappuccino", "Latte Macchiato", "Cold Brew", "Croissant"};
    private static final double[] PRICES = {2.40, 3.60, 3.40, 3.90, 4.10, 2.80};

    private OrderPayloads() {}

    public static List<String> generate(int count, long seed) {
        Random random = new Random(seed);
        String[] orders = new String[count];
        for (int i = 0; i < count; i++) {
            StringBuilder sb = new StringBuilder(512);
            sb.append("{\"orderId\":\"order-").append(i).append("\",");
            sb.append("\"customer\":{\"id\":\"cust-").append(random.nextInt(5000))
                    .append("\",\"loyaltyTier\":\"").append(random.nextBoolean() ? "GOLD" : "STANDARD").append("\"},");
            sb.append("\"store\":\"").append(STORES[random.nextInt(STORES.length)]).append("\",");
            sb.append("\"items\":[");
            int lines = 1 + random.nextInt(4);
            double total = 0;
            for (int l = 0; l < lines; l++) {
                int item = random.nextInt(ITEMS.length);
                int qty = 1 + random.nextInt(3);
                total += PRICES[item] * qty;
                if (l > 0) {
                    sb.append(',');
                }
                sb.append(String.format("{\"name\":\"%s\",\"quantity\":%d,\"unitPrice\":%.2f}", ITEMS[item], qty, PRICES[item]));
            }
            sb.append("],\"vat\":[");
            sb.append(String.format("{\"rate\":0.09,\"amount\":%.2f},{\"rate\":0.21,\"amount\":%.2f}", total * 0.07, total * 0.02));
            sb.append(String.format("],\"total\":%.2f,\"currency\":\"EUR\",\"status\":\"CREATED\"}", total));
            orders[i] = sb.toString();
        }
        return List.of(orders);
    }
}
