package ma.enset.kafkaspringcloudstream.handlers;

import ma.enset.kafkaspringcloudstream.events.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;

@Component
public class PageEventHandler {

    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return input -> {
            System.out.println("************");
            System.out.println(input.toString());
            System.out.println("************");
        };
    }
}
