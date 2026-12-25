# Basket Clock

<p align="center"><img src="docs/media/basket-clock.webp" alt="A round slice of watermelon fills up with 5,000 black seeds as the hours go round, then shows one day at a time" width="100%"></p>

When do people do their shopping? This watermelon is a clock, and every seed in it is a real grocery order.

**[Spin it round](https://michaelhoang8.github.io/basket-clock/)**. Point at an hour, pick a day, or see when people buy yogurt.

Behind it is a pipeline that counts 5,000 orders and 53,107 items, adds each new day as it turns up, learns when each kind
of food sells, and keeps the answers ready.

## Buy for Christmas

You're the buyer for a real British gift shop. It's 1 September, and you decide how many of each Christmas
item to order. Then the season plays out with the sales that really happened.

**[Play it here](https://michaelhoang8.github.io/basket-clock/christmas/)**

![Ordering six Christmas items, seeing four weeks of sales, then finding out what sold out and what was left over](docs/media/christmas.webp)

- **Last year's best sellers mostly slip.** 16 of the top 20 items of 2010 sold less in 2011.
- **Copying last year goes wrong both ways.** It misses 28% of the sales and still leaves 30% of the stock unsold.
- **Ordering half and then looking works better.** Four weeks of sales, then a second order, makes about 11% more
  profit on the same 97 items. If that second order takes eight weeks to arrive, it does worse than copying last year.

<details>
<summary>How it works and where it falls short</summary>

- The season runs from 1 September to 9 December, because the records stop on 9 December 2011. An item counts as
  Christmas if its name says so. The 97 items sold at least 200 units in 2010 and were still on sale in 2011.
- The second order averages two guesses for the rest of the season: the same as last year, and this year's first
  four weeks scaled up by how the whole range sold last year. The even split was the best of three mixes I tried (£98,118,
  against £95,450 for this year only and £94,792 for last year only), and there is only one Christmas to test it on.
- The records show prices, not what the shop paid. Profit assumes each item costs half its price and leftovers fetch
  a quarter of it. Both can be changed on the page.
- Records show what sold, not what people wanted. If an item ran out in 2011, its real demand was higher.
- Orders that were cancelled in full are left out. The two yearly files repeat the first nine days of December 2010,
  which are counted once.
- The tests rebuild the item figures from the sales file and run all three rules in a separate Python version.

Rebuild the page with `python -m christmas.build`. `christmas/prepare.py` makes the sales file from the originals.

Data: Chen, D. (2012). [Online Retail II](https://doi.org/10.24432/C5CG6D). UCI Machine Learning Repository,
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Cut down to Christmas items and added up by day.
Typefaces: Kalnia and Albert Sans (SIL Open Font License).

</details>

## What happens to an order

| Step | What it does | Where |
| --- | --- | --- |
| It arrives | A day of orders is copied in all at once, so nothing ever reads half a file | `part0/prepare_data.py` |
| It's counted | Apache Spark adds up the items for each day, hour and kind of food. Counting everything and counting a day at a time have to give the same totals | `part1/`, `part2/` |
| It's ticked off | Redis remembers which days are done, so each run only does what's new. If Redis is wiped, it works that out again from the files | `part2/redis_notes.md` |
| It's learned from | A random forest in Spark guesses how much of anything sells in any hour. Every model is saved under its own name before it's used | `part3/` |
| It's kept ready | All 22,512 guesses go into Redis and swap over in one go, so nobody ever sees half of them | `part4/` |

Apache Airflow decides when each step runs (`dags/`), and it all runs on one computer with Docker Compose.

## Was the clever guess any good?

| Guess | Off by, on average |
| --- | --- |
| Same as usual for that food | 2.06 items |
| The random forest | 2.12 items |
| The same number for everything | 3.10 items |

Not really. It lost to the simplest sensible guess. One week of orders isn't enough to learn much more from.

## Run it

You need Docker Desktop. The first build takes a while, because it downloads Airflow, Spark and the rest.

```bash
docker compose up -d --build
docker compose run --rm spark python part0/prepare_data.py --download
docker compose run --rm spark python part1/processing/full/aggregate.py
docker compose run --rm spark python part2/processing/incremental/aggregate.py
docker compose run --rm spark python part3/processing/ml/train.py
docker compose run --rm spark python part4/processing/cache/refresh_cache.py
docker compose run --rm spark python part4/processing/cache/inference_cached.py 0 12 milk
```

Adding days one at a time, starting over, and what each check covers are in [docs/running.md](docs/running.md).

## Good to know

- The days are only numbered 0 to 6. Nobody wrote down which one was a Monday, so I don't guess.
- The guesses were checked on the same week they were learned from, so on a new week they'd be a bit worse.
- It's built for one computer and one Redis. A bigger setup would need a different kind of lock.
- It started as university coursework, which is why the folders are called part0 to part5.

## Checking it

A separate program counted all 53,107 items again in plain Python, and every one of the 21,574 totals matched. The tests
cover the same day turning up twice, days out of order, Redis losing its memory, and a refresh that stops halfway. CI runs
them with real Spark, and clicks through the page in a real browser on a computer and at phone size.

```bash
docker compose run --rm spark pytest -q tests
```

## Licences

The orders are [Orders Data on Kaggle](https://www.kaggle.com/datasets/karthickveerakumar/orders-data), shared by Karthick
Veerakumar, and aren't copied into this repository. The lettering is Coiny and Varela Round, both under the SIL Open Font
License, with copies in `docs/fonts`.
