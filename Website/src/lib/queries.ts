import { pool, query } from './db';
import { buildStrategies, compositeFromStrategies } from "./signals";
import { PredictionData } from './types';

export async function getPredictionDates(): Promise<string[]> {
  try {
    const result = await pool.query(`
      SELECT DISTINCT ("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date::text AS date
      FROM final_analysis
      ORDER BY date DESC
    `);
    return result.rows.map((row) => row.date as string);
  } catch (error) {
    console.error("Error fetching prediction dates:", error);
    return [];
  }
}

export async function getPredictions(date?: string): Promise<PredictionData[] | null> {
  try {
    const result = date
      ? await pool.query(
          `
            SELECT fa.*
            FROM final_analysis fa
            WHERE (fa."Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date = $1::date
            ORDER BY fa."Ticker" ASC
          `,
          [date]
        )
      : await pool.query(`
          WITH latest AS (
            SELECT MAX(("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date) AS max_date
            FROM final_analysis
          )
          SELECT fa.*
          FROM final_analysis fa
          JOIN latest l ON (fa."Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date = l.max_date
          ORDER BY fa."Ticker" ASC
        `);
    return result.rows as PredictionData[];
  } catch (error) {
    console.error("Error fetching predictions:", error);
    return null;
  }
}

export async function getPredictionsForDate(date: string): Promise<PredictionData[] | null> {
  return getPredictions(date);
}

import type {
  CompanyInfo,
  CompanySentiment,
  NewsItem,
  PredictionPoint,
  PricePoint,
  SentimentPoint,
  TickerBundle,
  WatchlistRow,
  MarketOverviewRow,
  ScreenerRow,
  OHLCPoint,
  AccuracyData,
  AccuracyRow,
  AccuracyTimeSeries,
  ComparisonBundle,
  ComparisonSeries,
  HealthScore,
  PeerComparisonRow,
  TopMoversData,
  DailySentimentRow,
} from "./types";

const STOP_WORDS = new Set(["limited", "ltd", "inc", "corporation", "corp", "co", "company", "plc", "the"]);

function significantWords(s: string): string[] {
  return s
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter((w) => w.length > 2 && !STOP_WORDS.has(w));
}

export async function getWatchlist(limit = 96): Promise<WatchlistRow[]> {
  const tickers = await query<{ ticker: string; longname: string | null }>(
    `SELECT "Ticker" as ticker, "longName" as longname
     FROM company_info
     ORDER BY "Ticker"
     LIMIT $1`,
    [limit]
  );

  const rows = await query<{ ticker: string; date: string; close: string }>(
    `WITH ranked AS (
       SELECT "Ticker" as ticker, "Date" as date, "Close" as close,
              ROW_NUMBER() OVER (PARTITION BY "Ticker" ORDER BY "Date" DESC) rn
       FROM stock_data
       WHERE "Close" > 0
     )
     SELECT ticker, date, close FROM ranked WHERE rn <= 30 ORDER BY ticker, date ASC`,
    []
  );

  const byTicker = new Map<string, { date: string; close: number }[]>();
  for (const r of rows) {
    const arr = byTicker.get(r.ticker) ?? [];
    arr.push({ date: r.date, close: parseFloat(r.close) });
    byTicker.set(r.ticker, arr);
  }

  const nameByTicker = new Map(tickers.map((t) => [t.ticker, t.longname ?? t.ticker]));

  const out: WatchlistRow[] = [];
  for (const [ticker, points] of byTicker) {
    if (points.length < 2) continue;
    const last = points[points.length - 1].close;
    const prev = points[points.length - 2].close;
    out.push({
      ticker,
      name: nameByTicker.get(ticker) ?? ticker,
      price: last,
      changePct: ((last - prev) / prev) * 100,
      spark: points.map((p) => p.close),
    });
  }
  out.sort((a, b) => a.ticker.localeCompare(b.ticker));
  return out;
}

export async function getPriceSeries(ticker: string, days: number): Promise<PricePoint[]> {
  const rows = await query<{ date: string; close: string; volume: string }>(
    `SELECT "Date" as date, "Close" as close, "Volume" as volume
     FROM stock_data
     WHERE "Ticker" = $1 AND "Close" > 0
     ORDER BY "Date" DESC
     LIMIT $2`,
    [ticker, days]
  );
  return rows
    .map((r) => ({ date: r.date, close: parseFloat(r.close), volume: parseInt(r.volume, 10) || 0 }))
    .reverse();
}

export async function getSentimentSeries(ticker: string): Promise<SentimentPoint[]> {
  const rows = await query<{ date: string; sentiment: string; score: string }>(
    `SELECT "Prediction_Date" as date, "Sentiment" as sentiment, "Sentiment_Score" as score
     FROM final_analysis
     WHERE "Ticker" = $1
     ORDER BY "Prediction_Date" ASC`,
    [ticker]
  );
  return rows.map((r) => ({
    date: r.date,
    sentiment: r.sentiment,
    score: Math.round(parseFloat(r.score) * 100),
  }));
}

export async function getLatestAnalysis(ticker: string) {
  const rows = await query<{
    prediction_date: string;
    predicted_closing_price: string;
    last_close: string;
    r2_score: string;
    sentiment: string;
    sentiment_score: string;
    model_type: string | null;
    cv_rmse: string | null;
    top_features: string | null;
  }>(
    `WITH latest AS (
       SELECT MAX(("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date) AS max_date
       FROM final_analysis
     ),
     preferred AS (
       SELECT "Prediction_Date" as prediction_date,
              "Predicted_Closing_Price" as predicted_closing_price,
              "Last_Close" as last_close,
              "R2_Score" as r2_score,
              "Sentiment" as sentiment,
              "Sentiment_Score" as sentiment_score,
              "Model_Type" as model_type,
              "CV_RMSE" as cv_rmse,
              "Top_Features" as top_features
       FROM final_analysis
       WHERE "Ticker" = $1
         AND ("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date = (SELECT max_date FROM latest)
       LIMIT 1
     ),
     fallback AS (
       SELECT "Prediction_Date" as prediction_date,
              "Predicted_Closing_Price" as predicted_closing_price,
              "Last_Close" as last_close,
              "R2_Score" as r2_score,
              "Sentiment" as sentiment,
              "Sentiment_Score" as sentiment_score,
              "Model_Type" as model_type,
              "CV_RMSE" as cv_rmse,
              "Top_Features" as top_features
       FROM final_analysis
       WHERE "Ticker" = $1
       ORDER BY "Prediction_Date" DESC
       LIMIT 1
     )
     SELECT * FROM preferred
     UNION ALL
     SELECT * FROM fallback
     WHERE NOT EXISTS (SELECT 1 FROM preferred)
     LIMIT 1`,
    [ticker]
  );
  const row = rows[0];
  if (!row) return null;
  return {
    predictionDate: row.prediction_date,
    predictedClose: parseFloat(row.predicted_closing_price),
    lastClose: parseFloat(row.last_close),
    r2: parseFloat(row.r2_score),
    sentiment: row.sentiment,
    sentimentScore: parseFloat(row.sentiment_score),
    modelType: row.model_type,
    cvRmse: row.cv_rmse ? parseFloat(row.cv_rmse) : null,
    topFeatures: row.top_features ? JSON.parse(row.top_features) : null,
  };
}

export async function getPredictionHistory(ticker: string): Promise<PredictionPoint[]> {
  const rows = await query<{ date: string; predicted: string; actual: string }>(
    `SELECT "Date" as date, "Predicted_Closing_Price" as predicted, "Actual_Closing_Price" as actual
     FROM prediction_vs_actual
     WHERE "Ticker" = $1
     ORDER BY "Date" ASC`,
    [ticker]
  );
  return rows.map((r) => ({ date: r.date, predicted: parseFloat(r.predicted), actual: parseFloat(r.actual) }));
}

export async function getCompanyInfo(ticker: string): Promise<CompanyInfo | null> {
  const rows = await query<{
    ticker: string;
    longname: string | null;
    sector: string | null;
    industry: string | null;
    marketcap: string | null;
    trailingpe: string | null;
    profitmargins: string | null;
    change52week: string | null;
    totalrevenue: string | null;
    grossmargins: string | null;
    operatingmargins: string | null;
    totalcash: string | null;
    totaldebt: string | null;
    fulltimeemployees: string | null;
    sharesoutstanding: string | null;
    floatshares: string | null;
  }>(
    `SELECT "Ticker" as ticker, "longName" as longname, sector, industry,
            "marketCap" as marketcap, "trailingPE" as trailingpe,
            "profitMargins" as profitmargins, "52WeekChange" as change52week,
            "totalRevenue" as totalrevenue, "grossMargins" as grossmargins,
            "operatingMargins" as operatingmargins, "totalCash" as totalcash,
            "totalDebt" as totaldebt, "fullTimeEmployees" as fulltimeemployees,
            "sharesOutstanding" as sharesoutstanding, "floatShares" as floatshares
     FROM company_info WHERE "Ticker" = $1`,
    [ticker]
  );
  const row = rows[0];
  if (!row) return null;
  return {
    ticker: row.ticker,
    longName: row.longname,
    sector: row.sector,
    industry: row.industry,
    marketCap: row.marketcap ? parseFloat(row.marketcap) : null,
    trailingPE: row.trailingpe ? parseFloat(row.trailingpe) : null,
    profitMargins: row.profitmargins ? parseFloat(row.profitmargins) : null,
    change52Week: row.change52week ? parseFloat(row.change52week) : null,
    totalRevenue: row.totalrevenue ? parseFloat(row.totalrevenue) : null,
    grossMargins: row.grossmargins ? parseFloat(row.grossmargins) : null,
    operatingMargins: row.operatingmargins ? parseFloat(row.operatingmargins) : null,
    totalCash: row.totalcash ? parseFloat(row.totalcash) : null,
    totalDebt: row.totaldebt ? parseFloat(row.totaldebt) : null,
    fullTimeEmployees: row.fulltimeemployees ? parseInt(row.fulltimeemployees, 10) : null,
    sharesOutstanding: row.sharesoutstanding ? parseFloat(row.sharesoutstanding) : null,
    floatShares: row.floatshares ? parseFloat(row.floatshares) : null,
  };
}

/**
 * Compute a financial health score (0–100) from company fundamentals.
 * Aggregates margin quality, leverage, momentum, and valuation sub-scores.
 */
export function computeHealthScore(info: CompanyInfo, sectorAvgPE?: number): HealthScore {
  // --- Margin Quality (0–100): weighted average of profit, operating, gross margins ---
  const pm = info.profitMargins ?? 0;
  const om = info.operatingMargins ?? 0;
  const gm = info.grossMargins ?? 0;
  // Benchmark: 15% profit margin = ~70 score, 25%+ = ~90+
  const marginScore = Math.min(100, Math.max(0,
    (pm * 200 * 0.5) + (om * 200 * 0.3) + (gm * 100 * 0.2)
  ));

  // --- Leverage (0–100): cash vs debt ratio ---
  const cash = info.totalCash ?? 0;
  const debt = info.totalDebt ?? 1; // avoid division by 0
  const debtToCash = debt > 0 ? cash / debt : 10; // >1 is good
  // >2.0 = 90+, 1.0 = 70, 0.5 = 40, 0.1 = 10
  const leverageScore = Math.min(100, Math.max(0,
    debtToCash >= 2 ? 90 + Math.min(10, (debtToCash - 2) * 5) :
    debtToCash >= 1 ? 60 + debtToCash * 30 :
    debtToCash >= 0.3 ? debtToCash * 130 :
    debtToCash * 50
  ));

  // --- Momentum (0–100): 52-week change ---
  const wc = info.change52Week ?? 0;
  // +30% = ~80, 0% = 50, -30% = ~20
  const momentumScore = Math.min(100, Math.max(0, 50 + wc * 100));

  // --- Valuation (0–100): trailing PE relative to sector avg ---
  const pe = info.trailingPE ?? 0;
  const avgPE = sectorAvgPE ?? 25;
  let valuationScore = 50; // neutral default
  if (pe > 0 && pe < 100) {
    const peRatio = pe / avgPE; // <1 = undervalued, >1 = overvalued
    // 0.5x sector = 85, 1x = 60, 2x = 25
    valuationScore = Math.min(100, Math.max(0, 100 - peRatio * 40));
  }

  // --- Overall (weighted) ---
  const overall = Math.round(
    marginScore * 0.35 + leverageScore * 0.20 + momentumScore * 0.25 + valuationScore * 0.20
  );

  // Grade
  const grade = overall >= 85 ? "A+" :
    overall >= 75 ? "A" :
    overall >= 65 ? "B+" :
    overall >= 55 ? "B" :
    overall >= 45 ? "C+" :
    overall >= 35 ? "C" :
    overall >= 25 ? "D" : "F";

  return {
    overall,
    grade,
    marginQuality: Math.round(marginScore),
    leverage: Math.round(leverageScore),
    momentum: Math.round(momentumScore),
    valuation: Math.round(valuationScore),
  };
}

/**
 * Get peer companies in the same sector for comparison.
 */
export async function getPeerComparison(ticker: string): Promise<PeerComparisonRow[]> {
  // First get the sector of the current ticker
  const sectorRows = await query<{ sector: string | null }>(
    `SELECT sector FROM company_info WHERE "Ticker" = $1`, [ticker]
  );
  const sector = sectorRows[0]?.sector;
  if (!sector) return [];

  const rows = await query<{
    ticker: string;
    longname: string | null;
    industry: string | null;
    marketcap: string | null;
    totalrevenue: string | null;
    profitmargins: string | null;
    grossmargins: string | null;
    operatingmargins: string | null;
    trailingpe: string | null;
    change52week: string | null;
    totalcash: string | null;
    totaldebt: string | null;
  }>(
    `SELECT "Ticker" as ticker, "longName" as longname, industry,
            "marketCap" as marketcap, "totalRevenue" as totalrevenue,
            "profitMargins" as profitmargins, "grossMargins" as grossmargins,
            "operatingMargins" as operatingmargins, "trailingPE" as trailingpe,
            "52WeekChange" as change52week, "totalCash" as totalcash,
            "totalDebt" as totaldebt
     FROM company_info
     WHERE sector = $1
     ORDER BY "marketCap" DESC NULLS LAST
     LIMIT 12`,
    [sector]
  );

  return rows.map((r) => ({
    ticker: r.ticker,
    name: r.longname ?? r.ticker,
    industry: r.industry ?? "Other",
    marketCap: r.marketcap ? parseFloat(r.marketcap) : null,
    totalRevenue: r.totalrevenue ? parseFloat(r.totalrevenue) : null,
    profitMargins: r.profitmargins ? parseFloat(r.profitmargins) : null,
    grossMargins: r.grossmargins ? parseFloat(r.grossmargins) : null,
    operatingMargins: r.operatingmargins ? parseFloat(r.operatingmargins) : null,
    trailingPE: r.trailingpe ? parseFloat(r.trailingpe) : null,
    change52Week: r.change52week ? parseFloat(r.change52week) : null,
    totalCash: r.totalcash ? parseFloat(r.totalcash) : null,
    totalDebt: r.totaldebt ? parseFloat(r.totaldebt) : null,
    isCurrent: r.ticker === ticker,
  }));
}

export async function getCompanySentiment(ticker: string): Promise<CompanySentiment | null> {
  const rows = await query<{
    company: string;
    ticker: string;
    articlecount: number;
    sentiment: string;
    score: string;
    paragraph: string;
  }>(
    `SELECT "Company" as company, "Ticker" as ticker, "ArticleCount" as articlecount,
            "Sentiment" as sentiment, "Score" as score, "Paragraph" as paragraph
     FROM company_finbert_sentiments WHERE "Ticker" = $1`,
    [ticker]
  );
  const row = rows[0];
  if (!row) return null;
  return {
    company: row.company,
    ticker: row.ticker,
    articleCount: row.articlecount,
    sentiment: row.sentiment,
    score: Math.round(parseFloat(row.score) * 100),
    excerpt: row.paragraph?.slice(0, 220) ?? "",
  };
}

export async function getNewsForTicker(ticker: string, companySlug: string, limit = 8): Promise<NewsItem[]> {
  const words = significantWords(companySlug);
  if (words.length === 0) return [];
  const firstWord = words[0];

  const candidates = await query<{ source: string; publicationdate: string; content: string; link: string; company: string }>(
    `SELECT "Source" as source, "PublicationDate" as publicationdate, "Content" as content,
            "Link" as link, "Company" as company
     FROM "News"
     WHERE lower("Company") LIKE '%' || $1 || '%'
     ORDER BY "PublicationDate" DESC
     LIMIT 300`,
    [firstWord]
  );

  const scored = candidates
    .map((c) => {
      const companyWords = new Set(significantWords(c.company));
      const overlap = words.filter((w) => companyWords.has(w)).length;
      return { ...c, overlap };
    })
    .filter((c) => c.overlap >= Math.min(2, words.length))
    .sort((a, b) => b.overlap - a.overlap || (a.publicationdate < b.publicationdate ? 1 : -1))
    .slice(0, limit);

  return scored.map((c) => ({
    source: c.source,
    publicationDate: c.publicationdate,
    headline: c.content,
    link: c.link,
  }));
}

export async function getTickerBundle(ticker: string, rangeDays: number): Promise<TickerBundle | null> {
  const [series, sentimentSeries, companyInfo, companySentiment, analysis, predictionHistory] = await Promise.all([
    getPriceSeries(ticker, Math.max(rangeDays, 60)),
    getSentimentSeries(ticker),
    getCompanyInfo(ticker),
    getCompanySentiment(ticker),
    getLatestAnalysis(ticker),
    getPredictionHistory(ticker),
  ]);

  if (series.length === 0) return null;

  const trimmedSeries = series.slice(-rangeDays);
  const last = series[series.length - 1];
  const prev = series[series.length - 2] ?? last;
  const changePct = ((last.close - prev.close) / prev.close) * 100;

  const vols = series.slice(-30).map((p) => p.volume);
  const avgVolume30d = vols.reduce((a, b) => a + b, 0) / (vols.length || 1);

  const companySlug = companySentiment?.company ?? companyInfo?.longName ?? ticker;
  const news = await getNewsForTicker(ticker, companySlug);

  const strategies = buildStrategies(
    series,
    last.close,
    analysis?.predictedClose ?? null,
    analysis?.sentiment ?? null,
    analysis ? analysis.sentimentScore : null,
    analysis?.r2 ?? null
  );

  const healthScore = companyInfo ? computeHealthScore(companyInfo) : null;

  return {
    ticker,
    name: companyInfo?.longName ?? ticker,
    price: last.close,
    changePct,
    volume: last.volume,
    avgVolume30d,
    series: trimmedSeries,
    sentimentSeries,
    companyInfo,
    companySentiment,
    news,
    strategies,
    predictionHistory,
    analysis,
    healthScore,
  };
}


/* ==================== NEW QUERIES FOR DASHBOARD FEATURES ==================== */

/**
 * Market Overview: joins company_info + final_analysis (latest) + stock_data (latest price)
 * Returns one row per stock with sector, prediction, sentiment, and signal.
 */
export async function getMarketOverview(): Promise<MarketOverviewRow[]> {
  const rows = await query<{
    ticker: string;
    longname: string | null;
    sector: string | null;
    industry: string | null;
    marketcap: string | null;
    last_close: string;
    predicted_return: string | null;
    sentiment: string | null;
    sentiment_score: string | null;
    r2_score: string | null;
  }>(`
    WITH latest_date AS (
      SELECT MAX(("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date) AS max_date
      FROM final_analysis
    ),
    latest_prices AS (
      SELECT DISTINCT ON ("Ticker") "Ticker", "Close", "Date"
      FROM stock_data
      WHERE "Close" > 0
      ORDER BY "Ticker", "Date" DESC
    )
    SELECT
      ci."Ticker" as ticker,
      ci."longName" as longname,
      ci.sector,
      ci.industry,
      ci."marketCap" as marketcap,
      COALESCE(lp."Close", 0) as last_close,
      fa."Predicted_Return_Pct" as predicted_return,
      fa."Sentiment" as sentiment,
      fa."Sentiment_Score" as sentiment_score,
      fa."R2_Score" as r2_score
    FROM company_info ci
    LEFT JOIN latest_prices lp ON ci."Ticker" = lp."Ticker"
    LEFT JOIN final_analysis fa
      ON ci."Ticker" = fa."Ticker"
      AND (fa."Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date = (SELECT max_date FROM latest_date)
    ORDER BY ci.sector, ci."Ticker"
  `);

  return rows.map((r) => {
    const predictedReturn = r.predicted_return ? parseFloat(r.predicted_return) : 0;
    const sentimentLabel = r.sentiment ?? "NEUTRAL";
    const sentimentScore = r.sentiment_score ? parseFloat(r.sentiment_score) : 0;
    const r2 = r.r2_score ? parseFloat(r.r2_score) : 0;

    // Derive a simple signal from predicted return + sentiment
    let signal: "BUY" | "HOLD" | "SELL" = "HOLD";
    let confidence = 50;
    if (predictedReturn > 0.3 && sentimentLabel !== "NEGATIVE") {
      signal = "BUY";
      confidence = Math.min(90, 55 + Math.abs(predictedReturn) * 8 + r2 * 20);
    } else if (predictedReturn < -0.3 && sentimentLabel !== "POSITIVE") {
      signal = "SELL";
      confidence = Math.min(90, 55 + Math.abs(predictedReturn) * 8 + r2 * 20);
    }

    return {
      ticker: r.ticker,
      name: r.longname ?? r.ticker,
      sector: r.sector ?? "Other",
      industry: r.industry ?? "Other",
      marketCap: r.marketcap ? parseFloat(r.marketcap) : 0,
      price: parseFloat(r.last_close),
      predictedReturn,
      sentiment: sentimentLabel,
      sentimentScore,
      r2,
      signal,
      confidence: Math.round(confidence),
    };
  });
}

export async function getTopMovers(): Promise<TopMoversData> {
  // Query to get the last 2 days of stock data for daily gainers/losers, 
  // plus volume spikes and predicted gainers/losers
  
  const rows = await query<{
    ticker: string;
    longname: string | null;
    sector: string | null;
    predicted_return: string | null;
    latest_close: string | null;
    prev_close: string | null;
    latest_volume: string | null;
    avg_volume: string | null;
  }>(`
    WITH latest_date AS (
      SELECT MAX(("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date) AS max_date
      FROM final_analysis
    ),
    recent_prices AS (
      SELECT 
        "Ticker", 
        "Close", 
        "Volume", 
        ROW_NUMBER() OVER (PARTITION BY "Ticker" ORDER BY "Date" DESC) as rn
      FROM stock_data
    ),
    volume_stats AS (
      SELECT
        "Ticker",
        AVG("Volume") as avg_vol
      FROM stock_data
      WHERE "Date" >= CURRENT_DATE - INTERVAL '30 days'
      GROUP BY "Ticker"
    )
    SELECT
      ci."Ticker" as ticker,
      ci."longName" as longname,
      ci.sector,
      fa."Predicted_Return_Pct" as predicted_return,
      p1."Close" as latest_close,
      p2."Close" as prev_close,
      p1."Volume" as latest_volume,
      v.avg_vol as avg_volume
    FROM company_info ci
    LEFT JOIN recent_prices p1 ON ci."Ticker" = p1."Ticker" AND p1.rn = 1
    LEFT JOIN recent_prices p2 ON ci."Ticker" = p2."Ticker" AND p2.rn = 2
    LEFT JOIN volume_stats v ON ci."Ticker" = v."Ticker"
    LEFT JOIN final_analysis fa
      ON ci."Ticker" = fa."Ticker"
      AND (fa."Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date = (SELECT max_date FROM latest_date)
  `);

  const processed = rows.map(r => {
    const latest = r.latest_close ? parseFloat(r.latest_close) : 0;
    const prev = r.prev_close ? parseFloat(r.prev_close) : 1;
    const dailyReturn = prev > 0 ? ((latest - prev) / prev) * 100 : 0;
    const predicted = r.predicted_return ? parseFloat(r.predicted_return) : 0;
    const latestVol = r.latest_volume ? parseFloat(r.latest_volume) : 0;
    const avgVol = r.avg_volume ? parseFloat(r.avg_volume) : 1;
    const volMultiple = avgVol > 0 ? latestVol / avgVol : 0;

    return {
      ticker: r.ticker,
      name: r.longname ?? r.ticker,
      sector: r.sector ?? "Other",
      dailyReturn,
      predictedReturn: predicted,
      volMultiple
    };
  });

  const dailySorted = [...processed].sort((a, b) => b.dailyReturn - a.dailyReturn);
  const predictedSorted = [...processed].sort((a, b) => b.predictedReturn - a.predictedReturn);
  const volSorted = [...processed].sort((a, b) => b.volMultiple - a.volMultiple);

  return {
    dailyGainers: dailySorted.slice(0, 5).map(r => ({ ...r, value: r.dailyReturn, type: "daily" })),
    dailyLosers: dailySorted.slice(-5).reverse().map(r => ({ ...r, value: r.dailyReturn, type: "daily" })),
    predictedGainers: predictedSorted.slice(0, 5).map(r => ({ ...r, value: r.predictedReturn, type: "predicted" })),
    predictedLosers: predictedSorted.slice(-5).reverse().map(r => ({ ...r, value: r.predictedReturn, type: "predicted" })),
    volumeSpikes: volSorted.slice(0, 5).map(r => ({ ...r, value: r.volMultiple, type: "volume" }))
  };
}

/**
 * Screener: similar to market overview but includes more fundamentals.
 */
export async function getScreenerData(): Promise<ScreenerRow[]> {
  const rows = await query<{
    ticker: string;
    longname: string | null;
    sector: string | null;
    industry: string | null;
    marketcap: string | null;
    trailingpe: string | null;
    profitmargins: string | null;
    grossmargins: string | null;
    change52week: string | null;
    last_close: string;
    predicted_return: string | null;
    sentiment: string | null;
    sentiment_score: string | null;
    r2_score: string | null;
  }>(`
    WITH latest_date AS (
      SELECT MAX(("Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date) AS max_date
      FROM final_analysis
    ),
    latest_prices AS (
      SELECT DISTINCT ON ("Ticker") "Ticker", "Close"
      FROM stock_data
      WHERE "Close" > 0
      ORDER BY "Ticker", "Date" DESC
    )
    SELECT
      ci."Ticker" as ticker,
      ci."longName" as longname,
      ci.sector,
      ci.industry,
      ci."marketCap" as marketcap,
      ci."trailingPE" as trailingpe,
      ci."profitMargins" as profitmargins,
      ci."grossMargins" as grossmargins,
      ci."52WeekChange" as change52week,
      COALESCE(lp."Close", 0) as last_close,
      fa."Predicted_Return_Pct" as predicted_return,
      fa."Sentiment" as sentiment,
      fa."Sentiment_Score" as sentiment_score,
      fa."R2_Score" as r2_score
    FROM company_info ci
    LEFT JOIN latest_prices lp ON ci."Ticker" = lp."Ticker"
    LEFT JOIN final_analysis fa
      ON ci."Ticker" = fa."Ticker"
      AND (fa."Prediction_Date" AT TIME ZONE 'Asia/Kolkata')::date = (SELECT max_date FROM latest_date)
    ORDER BY ci."Ticker"
  `);

  return rows.map((r) => {
    const predictedReturn = r.predicted_return ? parseFloat(r.predicted_return) : 0;
    const sentimentLabel = r.sentiment ?? "NEUTRAL";
    const sentimentScore = r.sentiment_score ? parseFloat(r.sentiment_score) : 0;
    const r2 = r.r2_score ? parseFloat(r.r2_score) : 0;

    let signal: "BUY" | "HOLD" | "SELL" = "HOLD";
    let confidence = 50;
    if (predictedReturn > 0.3 && sentimentLabel !== "NEGATIVE") {
      signal = "BUY";
      confidence = Math.min(90, 55 + Math.abs(predictedReturn) * 8 + r2 * 20);
    } else if (predictedReturn < -0.3 && sentimentLabel !== "POSITIVE") {
      signal = "SELL";
      confidence = Math.min(90, 55 + Math.abs(predictedReturn) * 8 + r2 * 20);
    }

    return {
      ticker: r.ticker,
      name: r.longname ?? r.ticker,
      sector: r.sector ?? "Other",
      industry: r.industry ?? "Other",
      price: parseFloat(r.last_close),
      predictedReturn,
      sentiment: sentimentLabel,
      sentimentScore,
      r2,
      trailingPE: r.trailingpe ? parseFloat(r.trailingpe) : null,
      profitMargins: r.profitmargins ? parseFloat(r.profitmargins) : null,
      grossMargins: r.grossmargins ? parseFloat(r.grossmargins) : null,
      change52Week: r.change52week ? parseFloat(r.change52week) : null,
      marketCap: r.marketcap ? parseFloat(r.marketcap) : null,
      signal,
      confidence: Math.round(confidence),
    };
  });
}

/**
 * OHLC data for candlestick charts.
 */
export async function getOHLCData(ticker: string, days: number): Promise<OHLCPoint[]> {
  const rows = await query<{
    date: string;
    open: string;
    high: string;
    low: string;
    close: string;
    volume: string;
  }>(
    `SELECT "Date" as date, "Open" as open, "High" as high, "Low" as low, "Close" as close, "Volume" as volume
     FROM stock_data
     WHERE "Ticker" = $1 AND "Close" > 0
     ORDER BY "Date" DESC
     LIMIT $2`,
    [ticker, days]
  );
  return rows
    .map((r) => ({
      date: r.date,
      open: parseFloat(r.open),
      high: parseFloat(r.high),
      low: parseFloat(r.low),
      close: parseFloat(r.close),
      volume: parseInt(r.volume, 10) || 0,
    }))
    .reverse();
}

/**
 * Accuracy metrics computed from prediction_vs_actual.
 */
export async function getAccuracyData(): Promise<AccuracyData> {
  // Get all prediction vs actual data with company names and latest model R2
  const rows = await query<{
    ticker: string;
    name: string | null;
    date: string;
    predicted: string;
    actual: string;
    current_close: string | null;
    r2_score: string | null;
  }>(`
    WITH latest_fa AS (
      SELECT DISTINCT ON ("Ticker") "Ticker", "R2_Score" as r2_score
      FROM final_analysis
      WHERE "R2_Score" IS NOT NULL
      ORDER BY "Ticker", "Prediction_Date" DESC
    )
    SELECT pva."Ticker" as ticker,
           ci."longName" as name,
           pva."Date" as date,
           pva."Predicted_Closing_Price" as predicted,
           pva."Actual_Closing_Price" as actual,
           fa."Last_Close" as current_close,
           fa.r2_score as r2_score
    FROM prediction_vs_actual pva
    LEFT JOIN company_info ci ON pva."Ticker" = ci."Ticker"
    LEFT JOIN latest_fa fa ON pva."Ticker" = fa."Ticker"
    LEFT JOIN final_analysis forecast
      ON forecast."Ticker" = pva."Ticker"
      AND forecast."Prediction_Date" = pva."Date"
    WHERE pva."Actual_Closing_Price" > 0
      AND pva."Predicted_Closing_Price" > 0
      AND forecast."Last_Close" > 0
    ORDER BY pva."Date" ASC
  `);

  if (rows.length === 0) {
    return {
      overall: { totalPredictions: 0, mape: 0, directionAccuracy: 0, avgError: 0, rmse: 0 },
      comparison: {
        sampleSize: 0, startDate: null, endDate: null,
        model: { mae: 0, rmse: 0, r2: 0 }, baseline: { mae: 0, rmse: 0, r2: 0 },
      },
      returnMetrics: {
        sampleSize: 0, directionalAccuracyPct: 0, coinFlipAccuracyPct: 50,
        returnR2: 0, meanReturnBaselineR2: 0, top5UniverseSpreadPct: 0,
      },
      perTicker: [],
      timeSeries: [],
    };
  }

  // Time series (per prediction)
  const timeSeries: AccuracyTimeSeries[] = [];
  let totalAbsError = 0;
  let totalSquaredError = 0;
  let totalPctError = 0;
  let totalDirectionCorrect = 0;
  let total = 0;
  const modelErrors: number[] = [];
  const baselineErrors: number[] = [];
  const comparisonDates: string[] = [];
  const comparisonByTicker = new Map<string, { actuals: number[]; modelErrors: number[]; baselineErrors: number[] }>();
  const realizedReturns: { date: string; ticker: string; actual: number; predicted: number }[] = [];

  // Per-ticker aggregation
  const tickerMap = new Map<string, {
    name: string;
    r2: number | null;
    errors: number[];
    absErrors: number[];
    squaredErrors: number[];
    actuals: number[];
    pctErrors: number[];
    directionCorrect: number;
    count: number;
  }>();

  for (const r of rows) {
    const predicted = parseFloat(r.predicted);
    const actual = parseFloat(r.actual);
    const currentClose = Number(r.current_close);
    if (![predicted, actual, currentClose].every(Number.isFinite) || actual <= 0 || currentClose <= 0) continue;

    const error = predicted - actual;
    const absError = Math.abs(error);
    const squaredError = error * error;
    const pctError = (absError / actual) * 100;

    // We need prior close to check direction — approximate from actual vs predicted direction
    const directionCorrect = (predicted >= actual && actual >= 0) || (predicted < actual && actual < 0)
      ? true : pctError < 2; // fallback: within 2% counts as correct direction

    totalAbsError += absError;
    totalSquaredError += squaredError;
    totalPctError += pctError;
    if (directionCorrect) totalDirectionCorrect++;
    total++;
    modelErrors.push(error);
    baselineErrors.push(currentClose - actual);
    comparisonDates.push(r.date);
    const comparisonTicker = comparisonByTicker.get(r.ticker) ?? { actuals: [], modelErrors: [], baselineErrors: [] };
    comparisonTicker.actuals.push(actual);
    comparisonTicker.modelErrors.push(error);
    comparisonTicker.baselineErrors.push(currentClose - actual);
    comparisonByTicker.set(r.ticker, comparisonTicker);
    const actualReturn = (actual - currentClose) / currentClose;
    const predictedReturn = (predicted - currentClose) / currentClose;
    realizedReturns.push({ date: r.date, ticker: r.ticker, actual: actualReturn, predicted: predictedReturn });

    timeSeries.push({
      date: r.date,
      mape: pctError,
      directionCorrect,
      error: error,
      ticker: r.ticker,
    });

    // Per ticker
    const existing = tickerMap.get(r.ticker) ?? {
      name: r.name ?? r.ticker,
      r2: r.r2_score !== null && r.r2_score !== undefined ? parseFloat(r.r2_score) : null,
      errors: [],
      absErrors: [],
      squaredErrors: [],
      actuals: [],
      pctErrors: [],
      directionCorrect: 0,
      count: 0,
    };
    if (existing.r2 === null && r.r2_score !== null && r.r2_score !== undefined) {
      existing.r2 = parseFloat(r.r2_score);
    }
    existing.errors.push(error);
    existing.absErrors.push(absError);
    existing.squaredErrors.push(squaredError);
    existing.actuals.push(actual);
    existing.pctErrors.push(pctError);
    if (directionCorrect) existing.directionCorrect++;
    existing.count++;
    tickerMap.set(r.ticker, existing);
  }

  const perTicker: AccuracyRow[] = [];
  for (const [ticker, data] of tickerMap) {
    const mape = data.pctErrors.reduce((a, b) => a + b, 0) / data.count;
    const avgError = data.errors.reduce((a, b) => a + b, 0) / data.count;
    const avgAbsError = data.absErrors.reduce((a, b) => a + b, 0) / data.count;
    const rmse = Math.sqrt(data.squaredErrors.reduce((a, b) => a + b, 0) / data.count);

    // R2 score: model R2 from final_analysis, fallback to out-of-sample R2
    let r2 = data.r2 ?? 0;
    if (data.r2 === null && data.count > 1) {
      const meanActual = data.actuals.reduce((a, b) => a + b, 0) / data.count;
      const ssTot = data.actuals.reduce((a, y) => a + Math.pow(y - meanActual, 2), 0);
      const ssRes = data.squaredErrors.reduce((a, b) => a + b, 0);
      r2 = ssTot > 0 ? Math.max(0, 1 - ssRes / ssTot) : 0;
    }

    perTicker.push({
      ticker,
      name: data.name,
      totalPredictions: data.count,
      mape,
      directionAccuracy: (data.directionCorrect / data.count) * 100,
      avgError,
      avgAbsError,
      rmse,
      r2,
    });
  }

  perTicker.sort((a, b) => a.mape - b.mape); // Best first

  const r2For = (key: "modelErrors" | "baselineErrors") => {
    const perTickerR2 = [...comparisonByTicker.values()].map(({ actuals, [key]: errors }) => {
      if (actuals.length < 2) return 0;
      const meanActual = actuals.reduce((sum, value) => sum + value, 0) / actuals.length;
      const totalSquares = actuals.reduce((sum, value) => sum + (value - meanActual) ** 2, 0);
      const residualSquares = errors.reduce((sum, error) => sum + error ** 2, 0);
      return totalSquares > 0 ? 1 - residualSquares / totalSquares : 0;
    });
    return perTickerR2.length ? perTickerR2.reduce((sum, value) => sum + value, 0) / perTickerR2.length : 0;
  };
  const metricsFor = (errors: number[], errorKey: "modelErrors" | "baselineErrors") => ({
    mae: errors.length ? errors.reduce((sum, error) => sum + Math.abs(error), 0) / errors.length : 0,
    rmse: errors.length ? Math.sqrt(errors.reduce((sum, error) => sum + error ** 2, 0) / errors.length) : 0,
    r2: r2For(errorKey),
  });
  const returnMean = realizedReturns.length
    ? realizedReturns.reduce((sum, row) => sum + row.actual, 0) / realizedReturns.length
    : 0;
  const returnTotalSquares = realizedReturns.reduce((sum, row) => sum + (row.actual - returnMean) ** 2, 0);
  const returnResidualSquares = realizedReturns.reduce((sum, row) => sum + (row.actual - row.predicted) ** 2, 0);
  const dailyReturns = new Map<string, typeof realizedReturns>();
  for (const row of realizedReturns) dailyReturns.set(row.date, [...(dailyReturns.get(row.date) ?? []), row]);
  const top5Spreads = [...dailyReturns.values()]
    .filter((daily) => daily.length >= 5)
    .map((daily) => {
      const topFive = [...daily].sort((a, b) => b.predicted - a.predicted).slice(0, 5);
      const topFiveMean = topFive.reduce((sum, row) => sum + row.actual, 0) / topFive.length;
      const universeMean = daily.reduce((sum, row) => sum + row.actual, 0) / daily.length;
      return (topFiveMean - universeMean) * 100;
    });

  return {
    overall: {
      totalPredictions: total,
      mape: total > 0 ? totalPctError / total : 0,
      directionAccuracy: total > 0 ? (totalDirectionCorrect / total) * 100 : 0,
      avgError: total > 0 ? totalAbsError / total : 0,
      rmse: total > 0 ? Math.sqrt(totalSquaredError / total) : 0,
    },
    comparison: {
      sampleSize: total,
      startDate: comparisonDates.length ? comparisonDates[0] : null,
      endDate: comparisonDates.length ? comparisonDates[comparisonDates.length - 1] : null,
      model: metricsFor(modelErrors, "modelErrors"),
      baseline: metricsFor(baselineErrors, "baselineErrors"),
    },
    returnMetrics: {
      sampleSize: realizedReturns.length,
      directionalAccuracyPct: realizedReturns.length
        ? (realizedReturns.filter((row) => Math.sign(row.actual) === Math.sign(row.predicted)).length / realizedReturns.length) * 100
        : 0,
      coinFlipAccuracyPct: 50,
      returnR2: returnTotalSquares > 0 ? 1 - returnResidualSquares / returnTotalSquares : 0,
      meanReturnBaselineR2: 0,
      top5UniverseSpreadPct: top5Spreads.length ? top5Spreads.reduce((sum, spread) => sum + spread, 0) / top5Spreads.length : 0,
    },
    perTicker,
    timeSeries,
  };
}

/**
 * Comparison bundle: normalised price series for multiple tickers.
 */
export async function getComparisonBundle(tickers: string[], days: number): Promise<ComparisonBundle> {
  const results: ComparisonSeries[] = [];

  for (const ticker of tickers.slice(0, 3)) {
    // Fetch price series
    const priceRows = await query<{ date: string; close: string }>(
      `SELECT "Date" as date, "Close" as close
       FROM stock_data
       WHERE "Ticker" = $1 AND "Close" > 0
       ORDER BY "Date" DESC
       LIMIT $2`,
      [ticker, days]
    );

    const prices = priceRows
      .map((r) => ({ date: r.date, close: parseFloat(r.close) }))
      .reverse();

    if (prices.length === 0) continue;

    const basePrice = prices[0].close;
    const series = prices.map((p) => ({
      date: p.date,
      close: p.close,
      normalised: ((p.close - basePrice) / basePrice) * 100,
    }));

    // Fetch company info + latest prediction
    const infoRows = await query<{
      longname: string | null;
      sector: string | null;
      trailingpe: string | null;
      profitmargins: string | null;
      marketcap: string | null;
      change52week: string | null;
    }>(
      `SELECT "longName" as longname, sector, "trailingPE" as trailingpe,
              "profitMargins" as profitmargins, "marketCap" as marketcap,
              "52WeekChange" as change52week
       FROM company_info WHERE "Ticker" = $1`,
      [ticker]
    );
    const info = infoRows[0];

    const predRows = await query<{
      predicted_return: string | null;
      sentiment: string | null;
      r2_score: string | null;
    }>(`
      SELECT "Predicted_Return_Pct" as predicted_return, "Sentiment" as sentiment, "R2_Score" as r2_score
      FROM final_analysis
      WHERE "Ticker" = $1
      ORDER BY "Prediction_Date" DESC
      LIMIT 1
    `, [ticker]);
    const pred = predRows[0];

    const predictedReturn = pred?.predicted_return ? parseFloat(pred.predicted_return) : 0;
    const sentimentLabel = pred?.sentiment ?? "NEUTRAL";
    const r2 = pred?.r2_score ? parseFloat(pred.r2_score) : 0;

    let signal: "BUY" | "HOLD" | "SELL" = "HOLD";
    let confidence = 50;
    if (predictedReturn > 0.3 && sentimentLabel !== "NEGATIVE") {
      signal = "BUY";
      confidence = Math.min(90, 55 + Math.abs(predictedReturn) * 8 + r2 * 20);
    } else if (predictedReturn < -0.3 && sentimentLabel !== "POSITIVE") {
      signal = "SELL";
      confidence = Math.min(90, 55 + Math.abs(predictedReturn) * 8 + r2 * 20);
    }

    results.push({
      ticker,
      name: info?.longname ?? ticker,
      sector: info?.sector ?? "Other",
      predictedReturn,
      sentiment: sentimentLabel,
      trailingPE: info?.trailingpe ? parseFloat(info.trailingpe) : null,
      profitMargins: info?.profitmargins ? parseFloat(info.profitmargins) : null,
      marketCap: info?.marketcap ? parseFloat(info.marketcap) : null,
      change52Week: info?.change52week ? parseFloat(info.change52week) : null,
      signal,
      confidence: Math.round(confidence),
      series,
    });
  }

  return { tickers: results };
}

export async function getSentimentCalendar(ticker: string, days: number = 365): Promise<DailySentimentRow[]> {
  const t = ticker.toUpperCase();
  
  const rows = await query<{
    date: string;
    sentiment: string;
    score: number;
    article_count: number;
  }>(
    `SELECT 
      ("Date" AT TIME ZONE 'Asia/Kolkata')::date as date, 
      "Sentiment" as sentiment, 
      "Score" as score, 
      "Article_Count" as article_count 
     FROM company_daily_sentiments 
     WHERE "Ticker" = $1 
       AND "Date" >= CURRENT_DATE - ($2 || ' days')::interval
     ORDER BY "Date" ASC`,
    [t, days.toString()]
  );

  return rows.map(r => ({
    date: new Date(r.date).toISOString().split('T')[0],
    sentiment: r.sentiment ?? "NEUTRAL",
    score: r.score ? parseFloat(r.score.toString()) : 0,
    articleCount: r.article_count ? parseInt(r.article_count.toString(), 10) : 0,
  }));
}
