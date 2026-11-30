# My receipt scanner agent
Using google adk workflows, I've created an agent to scan receipts and load the data into duckdb. What I found most interesting is how I can incorporate Human In The Loop(HITL) and direct the process flows based on the response from the user.

## How to run
In your cli, navigate to the parent folder, receipt_extractor. I used UV so from that folder run the following command:
```
UV run adk web receipt_extractor_adk2_0
```
