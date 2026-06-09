package com.example.event;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Global exception handler — converts Bean Validation failures into HTTP 400 responses.
 * The response shape matches the cross-language contract:
 * { statusCode: 400, message: ["partitionKey must be a string"], error: "Bad Request" }
 */
@RestControllerAdvice
public class ValidationExceptionHandler {

    /**
     * Handles @Valid failures from @RequestBody and returns a structured 400 response.
     *
     * @param ex the validation exception thrown by Spring MVC
     * @return 400 response body with statusCode, message list, and error label
     */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> handleValidationErrors(MethodArgumentNotValidException ex) {
        // Collect all validation messages from the binding result.
        List<String> messages = ex.getBindingResult()
            .getFieldErrors()
            .stream()
            .map(fe -> fe.getDefaultMessage())
            .collect(Collectors.toList());

        // Build response map with consistent field order.
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("statusCode", 400);
        body.put("message", messages);
        body.put("error", "Bad Request");

        return new ResponseEntity<>(body, HttpStatus.BAD_REQUEST);
    }
}
