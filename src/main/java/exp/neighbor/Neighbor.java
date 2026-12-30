package exp.neighbor;

import com.sun.net.httpserver.HttpServer;
import exp.common.Args;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.Executors;

/**
 * 같은 노드의 이웃 파드. live-mib(기본 128MiB) 크기의 힙 밖 버퍼를 할당하고,
 * 요청마다 모든 페이지를 한 번씩 건드린 뒤 응답한다. 페이지가 회수되면 그 비용이 응답 시간에 드러난다.
 */
public class Neighbor {
    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        int port = args.i("port", 8080);
        int liveMib = args.i("live-mib", 128);
        ByteBuffer live = ByteBuffer.allocateDirect(liveMib * 1024 * 1024);
        for (int i = 0; i < live.capacity(); i += 4096) live.put(i, (byte) 1);
        HttpServer s = HttpServer.create(new InetSocketAddress(port), 128);
        s.setExecutor(Executors.newFixedThreadPool(8));
        s.createContext("/healthz", ex -> {
            ex.sendResponseHeaders(200, 2);
            ex.getResponseBody().write("ok".getBytes());
            ex.close();
        });
        s.createContext("/work", ex -> {
            long t = System.nanoTime();
            long sum = 0;
            synchronized (live) {
                for (int i = 0; i < live.capacity(); i += 4096) {
                    byte b = live.get(i);
                    live.put(i, (byte) (b + 1));
                    sum += b;
                }
            }
            byte[] body = ("{\"us\":" + (System.nanoTime() - t) / 1000 + ",\"sum\":" + sum + "}").getBytes();
            ex.sendResponseHeaders(200, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        s.start();
        System.out.println("neighbor up port=" + port + " live=" + liveMib + "MiB");
    }
}
