package com.dropengine.api.reservation;

import com.dropengine.api.idempotency.IdempotencyService;
import com.dropengine.api.session.BuyerSession;
import com.dropengine.api.session.BuyerSessionService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api")
public class HoldController {

    private final BuyerSessionService sessionService;
    private final HoldService holdService;

    public HoldController(BuyerSessionService sessionService, HoldService holdService) {
        this.sessionService = sessionService;
        this.holdService = holdService;
    }

    @PostMapping("/events/{eventId}/holds")
    public ResponseEntity<String> createHold(
            @PathVariable UUID eventId,
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody HoldDtos.CreateHoldRequest request
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        IdempotencyService.ExecutionResult<HoldDtos.HoldResponse> result =
                holdService.createHold(eventId, request.seatId(), buyer, idempotencyKey);
        return result.toResponseEntity();
    }

    @GetMapping("/holds/{holdId}")
    public HoldDtos.HoldResponse getHold(
            @PathVariable UUID holdId,
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        return holdService.getHold(holdId, buyer);
    }

    @DeleteMapping("/holds/{holdId}")
    public HoldDtos.HoldResponse releaseHold(
            @PathVariable UUID holdId,
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        return holdService.releaseHold(holdId, buyer);
    }
}
