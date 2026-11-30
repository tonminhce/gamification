package com.vnpt.einvoice.gamification.leaderboard;

import com.vnpt.einvoice.gamification.api.CompanySettlementResponse;
import com.vnpt.einvoice.gamification.api.CompanySummaryResponse;
import com.vnpt.einvoice.gamification.api.DiscountResponse;
import com.vnpt.einvoice.gamification.api.PointsResponse;
import com.vnpt.einvoice.gamification.api.RankResponse;
import com.vnpt.einvoice.gamification.event.EventValidation;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@Validated
@RestController
@ConditionalOnProperty(name = "app.roles.read-api-enabled", havingValue = "true", matchIfMissing = true)
public class CompanyController {

    private final LeaderboardService leaderboardService;

    public CompanyController(LeaderboardService leaderboardService) {
        this.leaderboardService = leaderboardService;
    }

    @GetMapping("/api/companies/{companyId}/points")
    PointsResponse points(
            @PathVariable @NotBlank @Size(max = EventValidation.MAX_ID_LENGTH) @Pattern(regexp = EventValidation.ID_REGEX) String companyId
    ) {
        return leaderboardService.points(companyId);
    }

    @GetMapping("/api/companies/{companyId}/rank")
    RankResponse rank(
            @PathVariable @NotBlank @Size(max = EventValidation.MAX_ID_LENGTH) @Pattern(regexp = EventValidation.ID_REGEX) String companyId
    ) {
        return leaderboardService.rank(companyId);
    }

    @GetMapping("/api/companies/{companyId}/discount")
    ResponseEntity<DiscountResponse> discount(
            @PathVariable @NotBlank @Size(max = EventValidation.MAX_ID_LENGTH) @Pattern(regexp = EventValidation.ID_REGEX) String companyId
    ) {
        LeaderboardService.DiscountDecision decision = leaderboardService.discountWithSource(companyId);
        return ResponseEntity.ok()
                .header("X-Balance-Source", decision.balanceSource())
                .body(decision.response());
    }

    @GetMapping("/api/companies/{companyId}/settlement")
    CompanySettlementResponse settlement(
            @PathVariable @NotBlank @Size(max = EventValidation.MAX_ID_LENGTH) @Pattern(regexp = EventValidation.ID_REGEX) String companyId,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int limit
    ) {
        return leaderboardService.settlement(companyId, limit);
    }

    @GetMapping("/api/companies/{companyId}/summary")
    CompanySummaryResponse summary(
            @PathVariable @NotBlank @Size(max = EventValidation.MAX_ID_LENGTH) @Pattern(regexp = EventValidation.ID_REGEX) String companyId
    ) {
        return leaderboardService.summary(companyId);
    }
}
