MASTER RESEARCH & DEVELOPMENT PROMPT

QuantAI Research Atlas — Complete Final Sections

PART 11 — QUANTITATIVE VALIDATION STANDARDS

Every researched methodology must be evaluated using scientifically defensible quantitative research practices.

The objective is not to discover models that look impressive in historical charts. The objective is to identify models that demonstrate measurable, reproducible, out-of-sample value after realistic trading costs.

11.1 Mandatory Backtesting Standards

Explain and demonstrate:

- Chronological train/validation/test splits
- Walk-forward optimization and testing
- Out-of-sample evaluation
- Purging and embargo where appropriate
- Point-in-time data integrity
- Survivorship-bias prevention
- Look-ahead-bias prevention
- Corporate-action adjustments
- Realistic brokerage, taxes, fees and slippage
- Liquidity and capacity constraints
- Portfolio turnover
- Market impact
- Multiple-testing and selection bias
- Overfitting detection
- Model drift and retraining

For each concept, provide both a beginner-friendly explanation and a researcher-level explanation.

11.2 Performance Metrics

Support the following metrics where applicable:

Metric| Beginner explanation
CAGR| Average annual compounded growth
Sharpe Ratio| Return relative to overall volatility
Sortino Ratio| Return relative to downside volatility
Maximum Drawdown| Largest peak-to-trough decline
Win Rate| Percentage of winning trades or predictions, clearly defined
Profit Factor| Gross profits divided by gross losses
Information Coefficient| Relationship between predicted scores and realized returns
Rank IC| How well predicted stock rankings match realized return rankings
Turnover| How frequently portfolio holdings change
Calmar Ratio| Annualized return relative to maximum drawdown
Prediction Accuracy| How frequently predictions match observed outcomes
Calibration| Whether predicted probabilities match actual frequencies

Explain why prediction accuracy alone is insufficient for evaluating a trading strategy.

A model with 55% directional accuracy may be economically useful, while one with 70% accuracy may lose money after costs or poor payoff asymmetry.

These are illustrative possibilities, not actual performance results.

11.3 Baseline Comparisons

Compare ML approaches against appropriate simple alternatives:

- Buy and hold
- Equal-weight portfolios
- NIFTY 50 or relevant benchmark
- Traditional momentum
- Mean reversion
- Moving averages
- Linear regression
- Simple volatility models
- Existing rule-based research strategies

Every advanced model must answer:

Does it provide measurable incremental value over a simpler and cheaper alternative?

---

PART 12 — INTERACTIVE MODEL COMPARISON ENGINE

Build a dedicated comparison interface.

Users must be able to select two to five models and compare them side by side.

Include:

- Model purpose
- Prediction target
- Input features
- Data requirements
- Timeframe compatibility
- Training complexity
- Inference complexity
- Infrastructure requirements
- Interpretability
- Open-source availability
- Indian-market evidence
- Research maturity
- Known limitations

12.1 Example Comparison

Compare:

XGBoost vs LightGBM vs LSTM vs Transformer

For a daily stock-ranking task, explain:

1. Which model is easiest to implement?
2. Which needs more historical observations?
3. Which requires more computing resources?
4. Which can handle tabular features naturally?
5. Which needs more careful sequence modeling?
6. Which has stronger reproducible evidence for this specific task?
7. What would a fair experiment look like?

Do not declare a universal winner without task-specific evidence.

12.2 Visual Comparison

Include:

- Model comparison charts
- Complexity diagrams
- Data requirement comparisons
- Training workflow animations
- Evidence quality indicators
- Suitability matrices

Where measured benchmark results are unavailable, show qualitative assessments with documented assumptions rather than fabricated numbers.

---

PART 13 — INTERACTIVE AI/ML RESEARCH LABORATORY

Create an interactive educational research laboratory.

The laboratory must allow users to explore how AI/ML models could operate on Indian financial market data.

13.1 Inputs

Users should be able to select:

Market universe

- NIFTY 50
- NIFTY 100
- NIFTY 500
- Sector indices
- Custom universe

Timeframe

- Daily
- Weekly
- Monthly

Research objective

- Stock ranking
- Direction forecasting
- Return forecasting
- Volatility forecasting
- Market regime detection
- Portfolio optimization
- Risk prediction

Model

Choose from the relevant models in the encyclopedia.

13.2 Visual Workflow

Create an interactive pipeline:

Market Data → Feature Engineering → Model Training → Prediction → Signal Generation → Portfolio Construction → Backtesting → Performance Evaluation

Clicking each step must explain:

- What happens
- Why it is necessary
- What data enters
- What data comes out
- What mistakes are common

13.3 Interactive Stock-Ranking Example

Demonstrate a hypothetical monthly stock-selection workflow.

1. Select a universe of 100 stocks.
2. Calculate historical momentum, volatility, volume and other valid features.
3. Train a model using past observations.
4. Generate out-of-sample stock scores.
5. Rank the stocks.
6. Select the top 10.
7. Construct a portfolio.
8. Rebalance monthly.
9. Compare with a relevant benchmark.

Display a clear visual ranking table and portfolio construction diagram.

Use synthetic or explicitly sourced historical data.

Never present invented performance as a real backtest.

13.4 Interactive Prediction Example

Demonstrate the difference between:

- Predicting tomorrow's closing price
- Predicting tomorrow's return
- Predicting the probability of an upward move
- Ranking stocks by expected return
- Predicting future volatility

Explain why these are different modeling objectives.

13.5 Interactive Market Regime Example

Show a chart with hypothetical market regimes:

- Bullish
- Bearish
- Sideways
- High volatility

Allow users to adjust model assumptions and observe how regime classifications change.

Explain that market regimes are inferred and may be uncertain.

13.6 Simulation Integrity

Every demonstration must clearly identify whether it uses:

- Synthetic data
- Historical real data
- Published benchmark results
- Actual trained model predictions

If the dashboard does not execute real ML models, explicitly label its visualizations as educational simulations.

Do not create fake working controls or animations that imply actual model inference when none occurs.

---

PART 14 — OPEN-SOURCE IMPLEMENTATION RESOURCES

For every practical model, investigate available open-source implementations.

Research relevant tools including:

Machine learning

- scikit-learn
- XGBoost
- LightGBM
- CatBoost
- PyTorch
- TensorFlow

Time-series research

- statsmodels
- ARCH
- Darts
- GluonTS
- sktime
- NeuralForecast

Quantitative research

- Qlib
- vectorbt
- Backtrader
- FinRL
- PyPortfolioOpt
- Riskfolio-Lib

Data and infrastructure

- pandas
- Polars
- DuckDB
- PostgreSQL
- Parquet
- Apache Arrow
- Rust-based data processing

These are candidate tools, not mandatory dependencies.

For each relevant repository, verify:

- Repository URL
- License
- Commercial-use restrictions
- Maintenance activity
- Documentation quality
- Reproducibility
- Hardware requirements
- Supported datasets
- Implementation limitations

Prioritize tools that can integrate with our existing Python and Rust research systems.

Do not recommend replacing existing infrastructure without a clear technical justification.

---

PART 15 — OUR COMPANY'S REALISTIC INFRASTRUCTURE

This is one of the most important sections.

We are a quantitative research firm operating primarily on daily, weekly and monthly data.

We do not require nanosecond or millisecond predictions.

Our goal is to build a strong AI-assisted research capability using affordable infrastructure.

15.1 Practical Infrastructure Analysis

Evaluate:

- Existing developer workstations
- Standard CPU-based servers
- Optional consumer GPUs
- Local databases
- Parquet-based historical datasets
- Open-source experiment tracking
- Scheduled model training
- Batch prediction
- Local research dashboards

Explain which models can run on CPUs and which may benefit from GPUs.

Do not recommend GPU clusters without evidence of necessity.

15.2 Data Requirements

Identify practical Indian-market datasets for:

- Daily OHLCV
- Weekly OHLCV
- Monthly OHLCV
- Historical index constituents
- Sector classifications
- Corporate actions
- Financial fundamentals
- Market volatility
- Interest rates and macroeconomic indicators
- News and sentiment, where legally accessible

Identify potential free, paid and official sources.

Verify licensing and permitted use.

15.3 Infrastructure Cost Comparison

Provide indicative INR cost estimates for:

- Basic CPU research environment
- Mid-range local ML workstation
- Optional GPU workstation
- Cloud-based training
- Data storage
- Data acquisition
- Experiment tracking
- Research deployment

Clearly separate:

- One-time costs
- Monthly recurring costs
- Optional expenses
- Mandatory expenses

Never invent current prices. Use verified sources or clearly labeled assumptions.

---

PART 16 — HOW OUR RESEARCH FIRM CAN USE AI/ML

Create a major dashboard section titled:

"How Can Our Indian Trading Research Firm Actually Use AI/ML?"

The purpose is to translate the research encyclopedia into practical experiments.

Evaluate the following applications.

16.1 ML-Based Stock Ranking

Can machine learning rank Indian equities by expected future returns?

Investigate:

- Cross-sectional ranking
- Learning-to-rank models
- Momentum and volatility features
- Sector-relative ranking
- Monthly portfolio rebalancing

16.2 Market Regime Detection

Can models identify conditions in which existing strategies perform better or worse?

Investigate:

- Hidden Markov Models
- Clustering
- Volatility regimes
- Trend regimes
- Regime-conditioned strategy selection

16.3 Seasonality Research Enhancement

Investigate whether ML can improve existing daily, weekly and monthly seasonality research.

Potential experiments:

- Seasonality conditioned on market regime
- Seasonality conditioned on volatility
- Seasonality conditioned on trend
- Sector-specific seasonal patterns
- Model-based filtering of seasonal signals

16.4 Return and Direction Forecasting

Compare:

- Linear models
- Tree-based models
- Gradient boosting
- Deep learning
- Time-series foundation models

Evaluate whether more complex models outperform simple baselines out of sample.

16.5 Portfolio and Risk Research

Investigate:

- Volatility forecasting
- Risk-adjusted stock selection
- Portfolio allocation
- Correlation modeling
- Drawdown-risk estimation
- Dynamic position sizing

16.6 Research Automation

Investigate AI-assisted workflows for:

- Discovering papers
- Extracting research hypotheses
- Creating experiment specifications
- Generating reproducible code
- Reviewing backtests
- Detecting suspicious results
- Writing research reports

Require human review before adopting research conclusions or deploying strategies.

---

PART 17 — RESEARCH PRIORITIZATION ENGINE

Build a transparent scoring system to prioritize methodologies for our company.

Each methodology should receive an evidence-based assessment across:

Dimension| Weight
Practical relevance to daily/weekly/monthly research| 20%
Data availability| 15%
Research evidence quality| 20%
Implementation feasibility| 15%
Cost and infrastructure suitability| 10%
Interpretability| 10%
Potential incremental research value| 10%

Weights are initial defaults and must be adjustable.

Do not confuse this score with expected trading returns.

For every score, provide:

- Reasoning
- Supporting evidence
- Uncertainty
- Assumptions
- Missing information

Allow users to change weights and see rankings update.

17.1 Priority Categories

Classify methodologies as:

Start Now: Feasible with existing data and infrastructure.

Investigate Next: Promising but requiring additional validation.

Advanced Research: Higher complexity or uncertain benefits.

Infrastructure Dependent: Requires specialized data or systems.

Insufficient Evidence: Cannot currently justify prioritization.

---

PART 18 — HOW FIRMS MAY GENERATE ECONOMIC VALUE FROM AI/ML

Create a visually engaging section titled:

"How Can AI/ML Improve Trading Economics?"

Explain the major mechanisms.

Prediction Alpha

Models may identify predictive relationships not captured by existing methods.

Selection Alpha

Models may rank assets more effectively than simple rules.

Timing Alpha

Models may help identify more favorable entry or exit conditions.

Portfolio Alpha

Models may improve diversification or capital allocation.

Execution Alpha

Models may reduce trading costs or improve execution quality.

Risk Management

Models may help manage volatility, drawdowns, or exposure.

Research Productivity

AI tools may accelerate experimentation and documentation.

For every mechanism, explain:

1. How it works
2. What a firm needs
3. What the model produces
4. How the output affects decisions
5. How to measure the economic impact
6. Why the approach might fail

Do not promise increased returns.

Distinguish hypothetical economic mechanisms from demonstrated empirical improvements.

---

PART 19 — HFT VS OUR RESEARCH FIRM

Create a dedicated interactive comparison.

Dimension| HFT Firm| Our Research Firm
Primary horizon| Often microseconds to seconds, depending on strategy| Daily, weekly, monthly
Market data| Often high-frequency trades and order-book events| Primarily historical OHLCV
Infrastructure| Potentially specialized low-latency systems| Standard research computers and servers
Primary modeling objectives| Microstructure, execution, inventory, short-horizon forecasting| Ranking, forecasting, regimes, risk and portfolios
Model deployment| May require low-latency inference| Batch or scheduled inference
Main constraints| Latency, queue position, adverse selection, market impact| Data quality, overfitting, costs, robustness
Research opportunity| Execution and short-horizon trading efficiency| Medium-horizon predictive research and portfolio improvement

Explain that these are broad comparisons; individual firms and strategies vary.

19.1 HFT-to-Research Translation

For each HFT technique, answer:

- What problem does HFT solve with it?
- What data and infrastructure are required?
- Is the underlying idea transferable?
- Can a lower-frequency analogue be studied?
- What information would be lost?
- How should we validate the adapted idea?

Explicitly identify techniques that cannot meaningfully transfer to daily, weekly or monthly data.

---

PART 20 — PRACTICAL 90-DAY IMPLEMENTATION ROADMAP

Create a visual implementation roadmap for our company.

Days 1–30: Research Foundation

Objectives:

- Audit historical datasets
- Validate point-in-time integrity
- Build baseline research experiments
- Establish walk-forward testing
- Select initial ML candidates
- Create reproducible experiment templates

Suggested initial experiments:

1. LightGBM-based stock ranking
2. XGBoost directional classification
3. Hidden Markov Model regime analysis
4. GARCH volatility forecasting
5. ML-assisted seasonality filtering

These are research candidates, not proven profitable strategies.

Days 31–60: Model Evaluation

Objectives:

- Train baseline and candidate models
- Evaluate out-of-sample results
- Compare against existing strategies
- Include trading costs
- Analyze performance stability
- Reject models without measurable incremental value

Days 61–90: Research Integration

Objectives:

- Integrate promising models into research workflows
- Establish model monitoring
- Automate experiment reports
- Implement paper-trading or shadow evaluation where appropriate
- Document deployment requirements
- Prepare management-level research findings

Do not assume that a model should be deployed simply because it completed the research phase.

20.1 Milestone Dashboard

For every milestone show:

- Objective
- Tasks
- Dependencies
- Required datasets
- Required software
- Responsible role
- Estimated effort
- Deliverables
- Success criteria
- Risks
- Go/no-go decision

---

PART 21 — EXECUTIVE RESEARCH RECOMMENDATIONS

The dashboard must end with a concise, evidence-based executive summary.

Answer:

1. Which 10 methodologies are most practical for our company?
2. Which five experiments should we investigate first?
3. Which methodologies have credible Indian-market evidence?
4. Which methodologies require infrastructure we do not have?
5. Which approaches are promising but insufficiently validated?
6. Which models are easiest to implement?
7. Which models have the lowest infrastructure requirements?
8. Which models are most relevant to daily, weekly and monthly research?
9. What are the expected research deliverables?
10. How should we decide whether further investment is justified?

Do not rank methods solely by popularity or complexity.

Prioritize reproducibility, feasibility, evidence quality and incremental research value.

---

PART 22 — SOFTWARE ARCHITECTURE AND DELIVERABLES

Develop a maintainable, locally runnable application.

22.1 Suggested Project Structure

quantai-research-atlas/
├── README.md
├── package.json
├── index.html
├── src/
│   ├── app/
│   ├── components/
│   ├── pages/
│   ├── visualizations/
│   ├── simulations/
│   ├── data/
│   ├── hooks/
│   ├── utils/
│   └── styles/
├── research/
│   ├── models/
│   ├── hft-firms/
│   ├── indian-evidence/
│   ├── papers/
│   ├── practitioner-reviews/
│   └── source-registry.json
├── public/
├── tests/
└── docs/

Use a suitable structure rather than following this example rigidly.

22.2 Structured Research Dataset

Store every model as structured data.

Example:

{
  "id": "lightgbm",
  "name": "LightGBM",
  "category": "Gradient Boosting",
  "beginner_explanation": "",
  "technical_explanation": "",
  "prediction_tasks": [
    "stock_ranking",
    "return_regression",
    "direction_classification"
  ],
  "supported_timeframes": [
    "daily",
    "weekly",
    "monthly"
  ],
  "required_data": [],
  "indian_market_evidence": [],
  "research_sources": [],
  "open_source_repositories": [],
  "implementation_guide": "",
  "limitations": [],
  "evidence_quality": "unknown",
  "research_priority": null
}

The example is a schema illustration, not a completed research record.

All displayed evidence and scores must be derived from actual populated research records.

22.3 Mandatory Deliverables

Produce:

1. Complete locally runnable HTML application.
2. Source code.
3. Structured model encyclopedia.
4. HFT firm research database.
5. Indian-market research evidence database.
6. Source registry with citations.
7. Interactive educational visualizations.
8. Working simulations.
9. Model comparison engine.
10. Infrastructure comparison.
11. Research prioritization engine.
12. Practical 90-day adoption roadmap.
13. README with setup instructions.
14. Research methodology and limitations documentation.

---

PART 23 — DEVELOPMENT AND RESEARCH EXECUTION PROCESS

Do not immediately generate hundreds of shallow model cards.

Work in a disciplined sequence.

Stage 1 — Research Planning

Create a research taxonomy.

Identify candidate methodologies, sources, evidence requirements and validation criteria.

Deduplicate overlapping model names and concepts.

Stage 2 — Source Discovery

Research authoritative sources.

Prioritize original papers, verified repositories, official publications and reproducible experiments.

Create a source registry.

Stage 3 — Research Extraction

Populate structured records.

Every major claim must link to evidence.

Mark unsupported or unknown fields rather than inventing information.

Stage 4 — Evidence Audit

Check:

- Source accessibility
- Correct model attribution
- Indian-market relevance
- Firm-specific attribution
- Reported performance
- Publication dates
- Licensing
- Reproducibility

Stage 5 — Design and Prototype

Build the dashboard shell and navigation.

Create representative model pages and interactive examples.

Validate usability for beginners before expanding the catalog.

Stage 6 — Full Research Integration

Populate the verified catalog.

Connect model pages, firm profiles, evidence, comparisons and implementation guides.

Stage 7 — Interactive Simulations

Implement meaningful educational demonstrations.

Test controls and mathematical behavior.

Stage 8 — Quality Assurance

Check:

- Broken links
- Missing sources
- Unsupported claims
- Incorrect equations
- Misleading charts
- Fake interactive behavior
- Inconsistent model descriptions
- Mobile responsiveness
- Accessibility
- Application performance

Stage 9 — Final Research Audit

Verify that:

- Every model has a clear explanation.
- Every model has an actual output classification.
- Every important claim has evidence.
- Indian-market relevance is explicitly assessed.
- HFT firm claims are properly attributed.
- Practical recommendations respect our infrastructure.
- Simulated results are clearly labeled.
- No profitability claims are invented.

---

PART 24 — NON-NEGOTIABLE EDUCATIONAL RULES

The entire platform must use language that a non-technical person can understand.

For every technical concept:

First: Explain the concept simply.

Second: Show an everyday analogy.

Third: Demonstrate it visually.

Fourth: Explain its trading application.

Fifth: Explain how to implement and evaluate it.

Sixth: Provide technical depth for advanced users.

Never start with complex mathematics before explaining the intuition.

Every model should follow this learning sequence:

What Is It? → Why Does It Matter? → How Does It Work? → What Does It Predict? → How Do Firms Use It? → How Can We Use It? → How Do We Test It?

Provide a beginner/researcher toggle wherever appropriate.

Use Indian market examples and INR where useful.

---

PART 25 — FINAL SUCCESS CRITERIA

The project is successful only if the resulting platform allows a user to:

- Understand AI/ML fundamentals without prior technical knowledge.
- Explore the major quantitative trading model families.
- Understand what individual models actually predict.
- Learn how HFT firms use AI/ML, based on verifiable public evidence.
- Explore professional HFT architecture through interactive visualizations.
- Distinguish prediction, execution, portfolio and risk applications.
- Find credible Indian-market research evidence.
- Compare models objectively.
- Understand the infrastructure required.
- Identify open-source implementation resources.
- Learn how to turn model outputs into testable trading hypotheses.
- Understand why backtests can be misleading.
- Identify techniques suitable for daily, weekly and monthly research.
- Build a realistic research adoption plan.

FINAL INSTRUCTION TO THE CODING AGENT

Do not build a beautiful but empty dashboard.

Do not create 300 generic AI-generated descriptions without research.

Do not invent firm strategies, performance metrics, testimonials, source citations, or model capabilities.

Do not assume our company has institutional HFT infrastructure.

Do not confuse educational simulations with trained ML models or verified backtests.

Do not equate prediction accuracy with profitability.

Build an evidence-first, beginner-friendly, visually interactive AI/ML trading research encyclopedia that can genuinely educate our team and guide our next generation of quantitative research.

The platform must combine:

Education + Real Research + HFT Understanding + Indian Market Evidence + Open-Source Implementation + Practical Company Adoption.

Start by preparing the research taxonomy, source verification plan, application architecture and initial implementation milestones. Then execute the project systematically, reporting verified findings and unresolved research gaps as you proceed.
