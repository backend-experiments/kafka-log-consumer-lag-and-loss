package exp;

import java.util.Arrays;

/** 실행 모드 분기. 첫 인자가 모드, 나머지는 모드별 인자다. */
public final class Main {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("modes: q1-app q1-producer q2a-run q2b-seed q2b-app q2b-verify q3-run");
            System.exit(2);
        }
        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        switch (args[0]) {
            case "q1-app" -> exp.q1.Q1App.main(rest);
            case "q1-producer" -> exp.q1.Q1Producer.main(rest);
            case "q2a-run" -> exp.q2a.Q2aRun.main(rest);
            case "q2b-seed" -> exp.q2b.Q2bSeed.main(rest);
            case "q2b-app" -> exp.q2b.Q2bApp.main(rest);
            case "q2b-verify" -> exp.q2b.Q2bVerify.main(rest);
            case "q3-run" -> exp.q3.Q3Run.main(rest);
            default -> { System.err.println("unknown mode " + args[0]); System.exit(2); }
        }
    }
}
