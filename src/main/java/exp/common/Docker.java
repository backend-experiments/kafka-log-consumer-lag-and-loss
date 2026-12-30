package exp.common;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** 이 실험이 띄운 컨테이너에만 명령을 보낸다. 대상 이름이 kexp- 로 시작하지 않으면 거부한다. */
public final class Docker {
    public static String run(String... args) {
        String target = args[args.length - 1];
        guard(target);
        List<String> cmd = new ArrayList<>();
        cmd.add("docker");
        cmd.addAll(List.of(args));
        return exec(cmd);
    }

    /** 컨테이너의 주 프로세스를 VM 쪽에서 SIGKILL 한다(프로세스 장애 흉내, 재시작 정책이 적용된다). */
    public static String vmKill(String container) {
        guard(container);
        String pid = exec(List.of("docker", "inspect", "-f", "{{.State.Pid}}", container));
        String p = pid.substring(pid.indexOf(':') + 1).trim();
        if (!p.matches("\\d+") || p.equals("0")) return "no-pid:" + pid;
        return "pid=" + p + " " + exec(List.of("rdctl", "shell", "sudo", "kill", "-9", p));
    }

    private static void guard(String target) {
        if (!target.startsWith("kexp-")) throw new IllegalArgumentException("refuse non-experiment container: " + target);
    }

    private static String exec(List<String> cmd) {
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
