package exp.q2b;

import com.fasterxml.jackson.databind.ObjectMapper;
import exp.common.Args;

import java.io.File;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 처리 기록 파일로 유실(한 번도 처리 안 된 ID) · 중복(두 번 이상 처리된 ID)을 센다. */
public class Q2bVerify {
    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        int n = args.i("n", 3000);
        String out = args.req("out");
        int[] c = new int[n];
        List<String> lines = Files.readAllLines(new File(out, "processed.csv").toPath());
        for (String l : lines) if (!l.isBlank()) c[Integer.parseInt(l.split(",")[0])]++;
        long lost = 0, dupIds = 0, dupExtra = 0;
        for (int x : c) { if (x == 0) lost++; if (x > 1) { dupIds++; dupExtra += x - 1; } }
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("n", n); r.put("processedLines", lines.size()); r.put("lost", lost); r.put("dupIds", dupIds); r.put("dupExtra", dupExtra);
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(new File(out, "verify.json"), r);
        System.out.println("Q2B " + r);
    }
}
