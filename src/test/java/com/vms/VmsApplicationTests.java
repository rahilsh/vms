package com.vms;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest
@ActiveProfiles("test")
class VmsApplicationTests {

  @Test
  void contextLoads() {
    // Verifies all beans (batch job/step, reader/processor/writer, shedlock, scheduler) wire up.
  }
}
