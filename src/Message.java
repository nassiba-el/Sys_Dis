import java.util.Arrays;
import java.util.stream.Collectors;

public record Message(String sender, String payload, int lamport, int[]vc) {

    public String toWire() {
        String vector = Arrays.stream(vc)
                .mapToObj(Integer::toString)
                .collect(Collectors.joining(","));
        return sender + "|" + lamport + "|" + vector + "|"+ payload;
    }

    public static Message fromWire(String line) {
        if (line == null) {
            return null;
        }
        String[] parts = line.split("\\|", 4);
        if (parts.length < 4 || parts[0].isBlank() || parts[3].isBlank()) {
            return null;
        }
        try{
            int lamport = Integer.parseInt(parts[1]);
            int[] vc=  Arrays.stream(parts[2].split(",")).mapToInt(Integer::parseInt).toArray();
            return new Message(parts[0].trim(), parts[3].trim(), lamport, vc);
        }catch(NumberFormatException e){
            return null;
        }
    }
}