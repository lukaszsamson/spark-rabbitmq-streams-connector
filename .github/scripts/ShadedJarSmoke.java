import java.lang.reflect.Method;

/**
 * Smoke test for a distributable (shaded) connector jar.
 *
 * <p>Run with only the shaded jar and slf4j-api on the classpath. Building an
 * environment builder links the relocated client against everything it needs at
 * class-initialisation time, so a dependency missing from the shaded jar fails here
 * instead of in a user's Spark job.
 */
public class ShadedJarSmoke {
    private static final String PREFIX = "io.github.lukaszsamson.spark.shaded.";

    public static void main(String[] args) throws Exception {
        Class<?> environment = Class.forName(PREFIX + "com.rabbitmq.stream.Environment");
        Object builder = environment.getMethod("builder").invoke(null);
        Method oauth2 = builder.getClass().getMethod("oauth2");
        oauth2.setAccessible(true);
        oauth2.invoke(builder);
        for (String name : new String[] {
                "com.rabbitmq.client.credentials.TokenCredentialsManager",
                "com.google.gson.Gson",
                "io.netty.channel.Channel",
                "org.apache.qpid.proton.codec.EncoderImpl"}) {
            Class.forName(PREFIX + name);
        }
        for (String name : new String[] {
                "com.rabbitmq.stream.Environment",
                "com.rabbitmq.client.credentials.TokenCredentialsManager",
                "com.google.gson.Gson",
                "io.netty.channel.Channel"}) {
            try {
                Class.forName(name);
                throw new IllegalStateException(name + " is present without relocation");
            } catch (ClassNotFoundException expected) {
                // relocated only
            }
        }
        System.out.println("shaded jar OK");
    }
}
