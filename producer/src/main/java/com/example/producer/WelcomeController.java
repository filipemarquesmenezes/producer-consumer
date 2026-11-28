package com.example.producer;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class WelcomeController {
    @GetMapping("/messages")
    public String welcome() {
        return "redirect:/";
    }
}
