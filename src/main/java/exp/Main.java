package exp;

import java.util.Arrays;

/** 실행 모드 분기. 첫 인자가 모드, 나머지는 모드별 인자다. */
public final class Main {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("modes: consumer producer neighbor q2-run");
            System.exit(2);
        }
        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        switch (args[0]) {
            case "consumer" -> exp.consumer.ConsumerApp.main(rest);
            case "producer" -> exp.consumer.LogProducer.main(rest);
            case "neighbor" -> exp.neighbor.Neighbor.main(rest);
            case "q2-run" -> exp.q2.Q2Run.main(rest);
            default -> { System.err.println("unknown mode " + args[0]); System.exit(2); }
        }
    }
}
