package com.dropengine.api.session;

import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/sessions")
public class BuyerSessionController {

    private final BuyerSessionService sessionService;

    public BuyerSessionController(BuyerSessionService sessionService) {
        this.sessionService = sessionService;
    }

    @PostMapping
    public ResponseEntity<CreateSessionResponse> createSession(
            @RequestBody(required = false) CreateSessionRequest request
    ) {
        String displayName = request == null ? null : request.displayName();
        boolean simulated = request != null && Boolean.TRUE.equals(request.simulated());
        BuyerSessionService.IssuedSession issued = sessionService.createSession(displayName, simulated);
        return ResponseEntity.status(HttpStatus.CREATED).body(new CreateSessionResponse(
                issued.buyerId(),
                issued.sessionToken(),
                issued.displayName(),
                issued.simulated(),
                issued.createdAt()
        ));
    }

    @GetMapping("/me")
    public BuyerSessionResponse getCurrentSession(
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        return new BuyerSessionResponse(
                buyer.buyerId(),
                buyer.displayName(),
                buyer.simulated(),
                buyer.createdAt()
        );
    }

    public record CreateSessionRequest(
            @Size(max = 80) String displayName,
            Boolean simulated
    ) {}

    public record CreateSessionResponse(
            UUID buyerId,
            String sessionToken,
            String displayName,
            boolean simulated,
            Instant createdAt
    ) {}

    public record BuyerSessionResponse(
            UUID buyerId,
            String displayName,
            boolean simulated,
            Instant createdAt
    ) {}
}
