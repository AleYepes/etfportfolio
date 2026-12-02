### Key Econometric Considerations for Daily Factor Regressions

Daily factor regressions carry specific statistical nuances compared to monthly or weekly regressions:

#### A. Heteroskedasticity and Autocorrelation (HAC)

Daily asset returns exhibit volatility clustering and minor serial correlation. Standard Ordinary Least Squares (OLS) standard errors will underestimate true uncertainty, yielding artificially inflated $t$-statistics.

* **Fix:** Always estimate standard errors using **Newey-West / HAC (Heteroskedasticity and Autocorrelation Consistent)** covariance matrices with a lag parameter (typically 3–5 days for daily data).

#### B. Asynchronous Trading & Non-Synchronous Closes (Dimson Effect)

If you trade international ETFs listed in the US (e.g., `EEM`, `INDA`) or illiquid ETFs, the underlying assets stop trading hours before the US market close.

* Regressing an international ETF's daily returns against US factors (or global factors with different regional cutoffs) produces artificially low contemporaneous betas and high lagged betas.
* **Fix:** Add lagged factor terms ($F_{t-1}$) to the regression model to capture stale pricing effects:

$$R_{i,t} = \alpha_i + \boldsymbol{\beta}_0 \mathbf{F}_t + \boldsymbol{\beta}_1 \mathbf{F}_{t-1} + \epsilon_{i,t}$$

The true factor sensitivity is then the sum of the coefficients: $\boldsymbol{\beta}_{\text{total}} = \boldsymbol{\beta}_0 + \boldsymbol{\beta}_1$.

#### C. Calendar & Holiday Alignment

Different asset classes and international exchanges observe different trading holidays.

* Always **inner-join** ETF return series with factor return series on dates where both contain valid trading data. Never forward-fill missing daily returns with 0% or previous prices, as this artificially dilutes estimated factor loadings.
