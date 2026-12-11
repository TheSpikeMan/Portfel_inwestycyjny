CREATE OR REPLACE VIEW `projekt-inwestycyjny.Transactions.Present_instrument_view` (
  project_id OPTIONS (description = 'Identyfikator portfela, do którego należy pozycja.'),
  ticker OPTIONS (description = 'Symbol instrumentu z kartoteki portfela, używany do wyszukania notowania.'),
  instrument_id OPTIONS (description = 'Identyfikator instrumentu. Wraz z project_id identyfikuje pozycję w portfelu.'),
  instrument_type_id OPTIONS (description = 'Identyfikator typu instrumentu z dopasowanego wpisu w słowniku typów.'),
  instrument_type OPTIONS (description = 'Nazwa szczegółowego typu instrumentu ze słownika typów.'),
  instrument_type_main OPTIONS (description = 'Główna kategoria instrumentu ze słownika typów.'),
  current_amount OPTIONS (description = 'Saldo jednostek po zakupach, sprzedażach i wykupach. Wolumen każdej transakcji jest przeliczany przed sumowaniem na NUMERIC (do 9 miejsc po przecinku). Widok obejmuje pozycje o niezerowym saldzie.'),
  transaction_avg_price OPTIONS (description = 'Średni koszt zakupu jednostki w PLN, ważony liczbą jednostek pozostałych w partiach po rozliczeniu FIFO. Brak ceny lub kursu dla którejkolwiek pozostałej partii daje NULL.'),
  transaction_total_cost OPTIONS (description = 'Łączny koszt zakupu jednostek pozostałych po rozliczeniu FIFO, w PLN. Koszt każdej partii to pozostała liczba jednostek razy cena zakupu razy last_currency_close. Brak ceny lub kursu dla pozostałej partii daje NULL.'),
  calendar_date OPTIONS (description = 'Data ostatniego dostępnego notowania z ceną zamknięcia, zapisana jako tekst w formacie YYYY-MM-DD. Brak notowania daje NULL.'),
  current_price OPTIONS (description = 'Ostatnia dostępna cena zamknięcia instrumentu w PLN z tabeli Daily. Przy tej samej dacie notowanie portfela ma pierwszeństwo przed wspólnym. Brak notowania daje NULL.'),
  current_value OPTIONS (description = 'Wartość pozycji w PLN według ostatniego notowania, obliczona jako current_amount razy current_price. Brak ceny daje NULL.')
)
OPTIONS (description = 'Otwarte pozycje portfeli inwestycyjnych. Jeden wiersz odpowiada instrumentowi o niezerowym saldzie w danym portfelu i przedstawia liczbę jednostek, koszt zakupu pozostałych partii według FIFO oraz wycenę według ostatniej dostępnej ceny zamknięcia.')
AS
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

position_transactions AS (
  SELECT
    project_id,
    instrument_id,
    transaction_id,
    transaction_timestamp,
    transaction_type_group,
    CAST(transaction_amount AS NUMERIC) AS transaction_amount,
    CAST(transaction_amount_with_sign AS NUMERIC) AS transaction_amount_with_sign,
    transaction_price,
    last_currency_close
  FROM transactions_view_raw
  WHERE transaction_type_group IN ('Buy_amount', 'Sell_amount')
),

transactions_view AS (
  SELECT
    project_id,
    instrument_id,
    SUM(transaction_amount_with_sign) AS current_amount
  FROM position_transactions
  GROUP BY project_id, instrument_id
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
  WHERE `date` IS NOT NULL AND close IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY project_id, ticker
    ORDER BY `date` DESC
  ) = 1
),

transaction_view_present_instruments AS (
  SELECT
    tv.project_id,
    i.ticker,
    tv.instrument_id,
    i.instrument_type_id,
    tv.current_amount
  FROM transactions_view AS tv
  LEFT JOIN instruments AS i
    ON i.project_id = tv.project_id
    AND i.instrument_id = tv.instrument_id
  WHERE tv.current_amount <> 0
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
        SUM(IF(transaction_type_group = 'Buy_amount', transaction_amount, 0)) OVER purchase_order
          - COALESCE(
            SUM(IF(transaction_type_group = 'Sell_amount', transaction_amount, 0))
              OVER instrument_history,
            0
          )
      )
    ) AS remaining_amount
  FROM position_transactions
  -- Filtr działa po obliczeniu okien, więc suma sprzedaży obejmuje Sell i Wykup.
  QUALIFY transaction_type_group = 'Buy_amount'
  WINDOW
    instrument_history AS (PARTITION BY project_id, instrument_id),
    purchase_order AS (
      instrument_history
      ORDER BY transaction_timestamp, transaction_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
),

transaction_view_average_price AS (
  SELECT
    project_id,
    instrument_id,
    SUM(remaining_amount) AS current_volume,
    -- Koszt i średnia wymagają ceny i kursu dla każdej pozostałej partii.
    IF(
      COUNTIF(remaining_amount > 0 AND (transaction_price IS NULL OR last_currency_close IS NULL)) = 0,
      SAFE_DIVIDE(
        SUM(remaining_amount * transaction_price * last_currency_close),
        SUM(remaining_amount)
      ),
      NULL
    ) AS avg_buy_price,
    IF(
      COUNTIF(remaining_amount > 0 AND (transaction_price IS NULL OR last_currency_close IS NULL)) = 0,
      SUM(remaining_amount * transaction_price * last_currency_close),
      NULL
    ) AS total_cost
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
  -- Przy tej samej dacie notowanie projektu ma pierwszeństwo.
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY tvpi.project_id, tvpi.instrument_id
    ORDER BY d.calendar_date DESC, (d.project_id IS NOT NULL) DESC
  ) = 1
)

SELECT
  tvpi.project_id,
  tvpi.ticker,
  tvpi.instrument_id,
  it.instrument_type_id,
  it.instrument_type,
  it.instrument_type_main,
  CAST(tvpi.current_amount AS FLOAT64) AS current_amount,
  tvap.avg_buy_price AS transaction_avg_price,
  tvap.total_cost AS transaction_total_cost,
  CAST(tvpi.calendar_date AS STRING) AS calendar_date,
  tvpi.current_price,
  SAFE_MULTIPLY(tvpi.current_price, tvpi.current_amount) AS current_value
FROM transaction_view_present_instruments_with_quotes AS tvpi
LEFT JOIN transaction_view_average_price AS tvap
  ON tvap.project_id = tvpi.project_id
  AND tvap.instrument_id = tvpi.instrument_id
LEFT JOIN instrument_types AS it
  ON it.instrument_type_id = tvpi.instrument_type_id
ORDER BY tvpi.ticker;
