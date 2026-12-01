# Agile Workflow

Notes migrated from Google Docs, Discord, iMessage, team meetings, stand-ups, the in class agile sheet, GitHub issues and pull requests, and Databricks run history. Board: [GitHub Projects](https://github.com/users/ebrizuela1/projects/2)

| NetID | GitHub |
|---|---|
| ebriz2 | ebrizuela1 |
| astan27 | asxvi |
| kle539 | KhoiLe01 |
| dillonfp | dillonpath |

Source tags: *(GitHub)* issues, pull requests, and commits, *(Databricks)* job and run history, *(Piazza)* course announcements, *(slides)* the shared presentation deck.

## Sprint log

### Sprint 1: Oct 15 to Nov 1

**Scrum master:** Edgar

**Sprint goal:** Establish a goal and foundation for the project

#### Stand-ups

- Edgar: Find data
- Alex: Find data
- Khoi: Find data
- Dillon: Find data
- Blockers: Higher quality data behind paywall

#### Log

- Repository, first issues (slides, find data, team agreement), and project board set up. *(GitHub)*
- Board switched from the Scrum template to Kanban columns (Backlog, Ready, In progress, In review, Done). *(GitHub)*
- Data search across free news archives, market data APIs, and SEC filings, since paid sources were out of reach.

#### Retrospective

- What went well: Ample financial data
- What didn't: A wide variety of data could make it hard to analyze everything together
- What we'll change: N/A

#### Decisions

Edgar created the GitHub repository. Alex created the Databricks workspace. Everyone gained access and worked on a solid foundation for the project.

#### Other notes

Communication happens mainly over text when team members cannot meet after lecture.

### Sprint 2: Nov 1 to Nov 15

**Scrum master:** Khoi

**Sprint goal:** Get a rough draft of the project pipeline going and work on EDA and notebooks

#### Stand-ups

- Edgar: Work on EDA and brainstorm analysis
- Alex: Further data analysis
- Khoi: Work on pipeline
- Dillon: Work on decision tree
- Blockers: Higher quality data behind paywall

#### Log

- Proposal slides finished and added to the repository. *(GitHub, slides)*
- First pipeline draft connecting price, report, and news sources (Khoi).
- Decision tree experiments on early data (Dillon).
- EDA brainstorming on FNSPID coverage and gaps (Edgar, Alex).

#### Retrospective

- What went well: We found high quality data and worked on EDA
- What didn't: Getting good results from decision trees on the data
- What we'll change: Meetings move to text due to scheduling conflicts, with more regular check ins

#### Decisions

- FNSPID chosen as the news archive, since the Alpaca news API only returns recent articles.
- Work split by area: pipeline (Khoi), EDA (Edgar, Alex), models (Dillon).

#### Other notes

N/A

### Sprint 3: Nov 15 to Nov 30

**Scrum master:** Alex

**Sprint goal:** Finish the project and presentation before presenting

#### Stand-ups

- Edgar: Slide work and GitHub maintenance
- Alex: Slide work and GitHub maintenance
- Khoi: Grad student extension
- Dillon: Slide work and GitHub maintenance
- Blockers: Figuring out how presentations will be divided among the group

#### Log

- Shared Databricks setup: CLI, team catalog, full FNSPID ingested to bronze. *(Databricks)*
- Spark ML checked on serverless, smoke test fixes. *(GitHub)*
- Project requirements collected from Piazza. *(Piazza)*
- Pipeline merged into the repository and run on 3 stocks, then 10 and 25. *(GitHub, Databricks)*
- Per member EDA notebooks and write ups. *(GitHub)*

#### Retrospective

- What went well: We had better results than imagined
- What didn't: We did not beat the S&P
- What we'll change: N/A

#### Decisions

- We decided who presents what.
- The multisource pipeline becomes the project baseline, replacing the earlier weekly plan. *(GitHub)*
- Universe limited to stocks with headlines every month, so CAT, XOM, WMT first, then 10 and 25 stocks. *(Databricks)*

#### Other notes

- Alpaca keys shared through a Databricks secret scope, catalog access granted per member. *(Databricks)*
