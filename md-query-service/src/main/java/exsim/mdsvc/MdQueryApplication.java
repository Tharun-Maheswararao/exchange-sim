package exsim.mdsvc;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Market data and trade query service (plan section 9): stores every fill exactly once,
 * keeps order-level books from {@code md-updates}, serves an ITCH-style TCP feed, and
 * answers REST queries.
 */
@SpringBootApplication
public class MdQueryApplication {
    public static void main(String[] args) {
        SpringApplication.run(MdQueryApplication.class, args);
    }
}
