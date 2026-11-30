package exsim.risksvc;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Risk control service (plan section 8.3): owns limits (compacted {@code risk-limits}
 * topic), keeps positions and open orders in Postgres exactly once, and writes control
 * messages (kill switch, halt, resume, end of day) into the {@code orders} log.
 */
@SpringBootApplication
public class RiskServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(RiskServiceApplication.class, args);
    }
}
