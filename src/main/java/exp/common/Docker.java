package exp.common;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** 이 실험이 띄운 컨테이너에만 명령을 보낸다. 마지막 인자(컨테이너 이름)가 kexp- 로 시작하지 않으면 거부한다. */
public final class Docker {
    public static String run(String... args) {
        String target = args[args.length - 1];
        if (!target.startsWith("kexp-")) throw new IllegalArgumentException("refuse non-experiment container: " + target);
        List<String> cmd = new ArrayList<>();
        cmd.add("docker");
        cmd.addAll(List.of(args));
        try {
            Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes()).trim();
            int rc = p.waitFor();
            return rc + ":" + out;
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
