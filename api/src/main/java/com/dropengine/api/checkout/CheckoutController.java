package com.dropengine.api.checkout;

import com.dropengine.api.idempotency.IdempotencyService;
import com.dropengine.api.session.BuyerSession;
import com.dropengine.api.session.BuyerSessionService;
import org.springframework.http.ResponseEntity;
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
public class CheckoutController {

    private final BuyerSessionService sessionService;
    private final CheckoutService checkoutService;

    public CheckoutController(BuyerSessionService sessionService, CheckoutService checkoutService) {
        this.sessionService = sessionService;
        this.checkoutService = checkoutService;
    }

    @PostMapping("/holds/{holdId}/checkout")
    public ResponseEntity<String> startCheckout(
            @PathVariable UUID holdId,
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestBody(required = false) CheckoutDtos.StartCheckoutRequest request
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        String paymentMode = request == null ? null : request.paymentMode();
        IdempotencyService.ExecutionResult<CheckoutDtos.CheckoutAttemptResponse> result =
                checkoutService.startCheckout(holdId, paymentMode, buyer, idempotencyKey);
        return result.toResponseEntity();
    }

    @GetMapping("/checkout-attempts/{attemptId}")
    public CheckoutDtos.CheckoutAttemptResponse getCheckoutAttempt(
            @PathVariable UUID attemptId,
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        return checkoutService.getCheckoutAttempt(attemptId, buyer);
    }

    @GetMapping("/tickets/{ticketReference}")
    public CheckoutDtos.TicketResponse getTicket(
            @PathVariable String ticketReference,
            @RequestHeader(value = BuyerSessionService.SESSION_HEADER, required = false) String sessionToken
    ) {
        BuyerSession buyer = sessionService.requireBuyer(sessionToken);
        return checkoutService.getTicket(ticketReference, buyer);
    }
}
