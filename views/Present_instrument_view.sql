WITH
transactions_view_raw AS (
  SELECT *
  FROM `projekt-inwestycyjny.Transactions.Transactions_view`
),

daily_raw AS (
  SELECT *
  FROM `projekt-inwestycyjny.Dane_instrumentow.Daily`
),

instruments_raw AS (
  SELECT *
  FROM `projekt-inwestycyjny.Dane_instrumentow.Instruments`
),

instrument_types_raw AS (
  SELECT *
  FROM `projekt-inwestycyjny.Dane_instrumentow.Instrument_types`
),

instruments AS (
  SELECT
    project_id,
    instrument_id,
    ticker,
    instrument_type_id
  FROM instruments_raw
),

instrument_types AS (
  SELECT
    instrument_type_id,
    instrument_type,
    instrument_type_main
  FROM instrument_types_raw
),

transactions_view AS (
  SELECT
    SAFE_CAST(transaction_timestamp AS DATE) AS transaction_date,
    transaction_id,
    transaction_type,
    project_id,
    currency,
    transaction_amount,
    transaction_date_ticker_amount,
    transaction_price,
    instrument_id,
    ticker,
    instrument_type_id
  FROM transactions_view_raw
  WHERE transaction_type_group IN ('Buy_amount', 'Sell_amount')
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY project_id, ticker
    ORDER BY transaction_timestamp DESC
  ) = 1
),

transactions_view_max_instrument_age AS (
  SELECT
    project_id,
    instrument_id,
    MAX(age_of_instrument) AS age_of_instrument
  FROM transactions_view_raw
  GROUP BY project_id, instrument_id
),

daily AS (
  SELECT
    `date` AS calendar_date,
    project_id,
    ticker,
    close
  FROM daily_raw
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY project_id, ticker
    ORDER BY `date` DESC
  ) = 1
),

transaction_view_present_instruments AS (
  SELECT *
  FROM transactions_view
  WHERE transaction_date_ticker_amount <> 0
),

transaction_view_remaining_amount AS (
  SELECT
    project_id,
    instrument_id,
    transaction_price,
    last_currency_close,
    GREATEST(
      0,
      LEAST(
        transaction_amount_with_sign,
        transaction_date_buy_ticker_amount
          - COALESCE(cumulative_sell_amount_per_ticker, 0)
      )
    ) AS remaining_amount
  FROM transactions_view_raw
  WHERE transaction_type_group = 'Buy_amount'
),

transaction_view_average_price AS (
  SELECT
    project_id,
    instrument_id,
    SUM(remaining_amount) AS current_volume,
    SAFE_DIVIDE(
      SUM(remaining_amount * transaction_price * last_currency_close),
      SUM(remaining_amount)
    ) AS avg_buy_price,
    SUM(remaining_amount * transaction_price * last_currency_close)
      AS total_cost
  FROM transaction_view_remaining_amount
  GROUP BY project_id, instrument_id
  HAVING current_volume > 0
),

transaction_view_present_instruments_with_quotes AS (
  SELECT
    tvpi.*,
    d.calendar_date,
    d.close AS current_price
  FROM transaction_view_present_instruments AS tvpi
  LEFT JOIN daily AS d
    ON d.ticker = tvpi.ticker
    AND (d.project_id = tvpi.project_id OR d.project_id IS NULL)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY tvpi.project_id, tvpi.ticker
    ORDER BY (d.project_id IS NOT NULL) DESC
  ) = 1
)

SELECT
  tvpi.project_id,
  tvpi.ticker,
  tvpi.instrument_id,
  it.instrument_type_id,
  it.instrument_type,
  it.instrument_type_main,
  tvpi.transaction_date_ticker_amount AS current_amount,
  tvap.avg_buy_price AS transaction_avg_price,
  tvap.total_cost AS transaction_total_cost,
  CAST(tvpi.calendar_date AS STRING) AS calendar_date,
  tvpi.current_price,
  SAFE_MULTIPLY(
    tvpi.current_price,
    tvpi.transaction_date_ticker_amount
  ) AS current_value
FROM transaction_view_present_instruments_with_quotes AS tvpi
LEFT JOIN transaction_view_average_price AS tvap
  ON tvap.project_id = tvpi.project_id
  AND tvap.instrument_id = tvpi.instrument_id
LEFT JOIN instruments AS i
  ON i.project_id = tvpi.project_id
  AND i.instrument_id = tvpi.instrument_id
LEFT JOIN instrument_types AS it
  ON it.instrument_type_id = i.instrument_type_id
ORDER BY tvpi.ticker;