public record Message(String sender, String payload) {

    public String toWire() {
        return sender + ": " + payload;
    }

    public static Message fromWire(String line) {
        if (line == null) {
            return null;
        }
        String[] parts = line.split(":", 2);
        if (parts.length < 2 || parts[0].isBlank() || parts[1].isBlank()) {
            return null;
        }
        return new Message(parts[0].trim(), parts[1].trim());
    }
}