# SparkSQL Exercise — The Simpsons Dataset

- **Notebook:** [`SparkSQL_Training.ipynb`](SparkSQL_Training.ipynb)
- **Dataset:** The Simpsons Dataset from Kaggle (CSV files are excluded from this repository)
- **Environment:** macOS, JDK 21 (Amazon Corretto 21.0.11), Python 3.13.0, PySpark 4.3.0, Jupyter Notebook 7.7.0

> SparkSession initialization and the three starter example queries are included in `SparkSQL_Training.ipynb`.

---

## Setup: Loading Tables

```python
base_path = "/Users/benpitkovsky/Desktop/מדעי המחשב/שנה ג/סמסטר א/ביג דאטה/pyspark/simpsons"

df_lines = spark.read.format("csv").options(header="true").load(f"{base_path}/simpsons_script_lines.csv")
df_locations = spark.read.format("csv").options(header="true").load(f"{base_path}/simpsons_locations.csv")
df_episodes = spark.read.format("csv").options(header="true").load(f"{base_path}/simpsons_episodes.csv")

df_lines.createOrReplaceTempView("lines_table")
df_locations.createOrReplaceTempView("locations_table")
df_episodes.createOrReplaceTempView("episodes_table")

print("=== lines_table ===")
df_lines.printSchema()
print("=== locations_table ===")
df_locations.printSchema()
print("=== episodes_table ===")
df_episodes.printSchema()
```

---

## Section 1: Assignment Queries

### 1. First 50 locations containing `"Springfield"` (case-insensitive)

```python
spark.sql("""
    SELECT name
    FROM locations_table
    WHERE LOWER(name) LIKE '%springfield%'
""").show(50, False)
```

**Output:**

```text
+-----------------------------------------------+
|name                                           |
+-----------------------------------------------+
|Springfield Elementary School                  |
|Springfield Mall                               |
|Springfield Nuclear Power Plant                |
|Springfield Downs Dog Track                    |
|SPRINGFIELD DOWNS                              |
|SPRINGFIELD DOWN                               |
|SPRINGFIELD DOWNS PARKING LOT                  |
|Springfield Elementary School Playground       |
|Springfield Town Hall                          |
|Springfield Elementary School Hallway          |
|Springfield Elementary School Cafeteria        |
|Springfield Retirement Castle                  |
|Grampa's Room at Springfield Retirement Castle |
|Springfield Library                            |
|Springfield Elementary School Yard             |
|First Church of Springfield                    |
|Springfield Elementary School Library          |
|Springfield Airport                            |
|Springfield Police Station                     |
|Springfield Courthouse Steps                   |
|Springfield High School Football Field         |
|Springfield County                             |
|Springfield                                    |
|Lake Springfield                               |
|TOP OF MOUNT SPRINGFIELD                       |
|Springfield Plasma Center                      |
|Springfield Speedway                           |
|Springfield General Hospital                   |
|Springfield Street                             |
|Springfield Gorge                              |
|SPRINGFIELD HOSPITAL HALLWAY                   |
|Springfield Elementary School Grounds          |
|Springfield Museum                             |
|DREAMLIKE SUBURBAN SPRINGFIELD STREET          |
|Springfield High School                        |
|Springfield High School Gym                    |
|SPRINGFIELD REVOLVING RESTAURANT               |
|SPRINGFIELD JEWELRY STORE                      |
|SPRINGFIELD STARDUST BALLROOM                  |
|SPRINGFIELD COMMUNITY COLLEGE REGISTRATION     |
|SPRINGFIELD ART MUSEUM                         |
|Springfield Convention Center                  |
|Springfield Bank                               |
|SPRINGFIELD JAIL                               |
|Springfield National Forest                    |
|Springfield Elementary School Bus Stop         |
|Downtown Springfield                           |
|Springfield Prison                             |
|SPRINGFIELD COUNTY JAIL                        |
|RANDOM SHOTS OF SPRINGFIELD NUCLEAR POWER PLANT|
+-----------------------------------------------+
only showing top 50 rows
```

### 2. 20 quotes located in places containing `"Jerusalem"` (using `JOIN`)

```python
spark.sql("""
    SELECT loc.name, l.raw_text
    FROM lines_table l
    JOIN locations_table loc ON l.location_id = loc.id
    WHERE LOWER(loc.name) LIKE '%jerusalem%'
      AND l.speaking_line = 'true'
""").show(20, False)
```

**Output:**

```text
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|name                  |raw_text                                                                                                                                                                                  |
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|JERUSALEM ROYAL PALACE|Bart Simpson: I'm bored. Send in my jester.                                                                                                                                               |
|JERUSALEM ROYAL PALACE|Krusty the Clown: Hey, hey, King David! (GOES INTO ROUTINE) Ha, ha, how ya doin'? Now I'm not saying Jezebel's easy, but before she moved to Sodom, it was known for its pottery. (LAUGHS)|
|JERUSALEM ROYAL PALACE|Bart Simpson: What else you got?                                                                                                                                                          |
|JERUSALEM ROYAL PALACE|Krusty the Clown: Ahh... yeah... well, wait a minute, I got somethin' on the Canaanites. (MOAN) They are so stupid.                                                                       |
|JERUSALEM ROYAL PALACE|Bart Simpson: Methuselah, my oldest friend. Who did this to you?                                                                                                                          |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: (WEAK, PAINED GROAN) It was... Goliath.                                                                                                                                |
|JERUSALEM ROYAL PALACE|Bart Simpson: (PUZZLED) But Goliath is dead. I smote him myself. I smoted him good.                                                                                                       |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: No, it was his son, Goliath Two.                                                                                                                                       |
|JERUSALEM ROYAL PALACE|Bart Simpson: (MELODRAMATIC) Nooo... (THEN, STEELY) Goliath Two is gonna pay. And this time it's biblical.                                                                                |
|Jerusalem             |Bart Simpson: (ANNOYED) Quiet, you.                                                                                                                                                       |
|Jerusalem             |Santa's Little Helper: Oh, you've gotten pretty fat, Davey...                                                                                                                             |
|Jerusalem             |Goliath/nelson: (OMINOUS) Let's get it on...                                                                                                                                              |
|Jerusalem             |Santa's Little Helper: See ya later, Davey.                                                                                                                                               |
|Jerusalem             |Bart Simpson: You killed my best friend.                                                                                                                                                  |
|Jerusalem             |Goliath/nelson: You killed my father. Who was like a best friend.                                                                                                                         |
|Jerusalem             |Bart Simpson: All I need is my trusty sling and one good hard...                                                                                                                          |
|Jerusalem             |Bart Simpson: (TO GOLIATH, MEEKLY) Say, how's tomorrow for you?                                                                                                                           |
|Jerusalem             |Bart Simpson: (TRIUMPHANT) What say you now, Goliath? Without your precious hair, you no longer possess your fantastic strength!                                                          |
|Jerusalem             |Goliath/nelson: That's Samson, idiot.                                                                                                                                                     |
|Jerusalem             |Goliath/nelson: Let my proclamation go out across the land: Haw haw!                                                                                                                      |
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
only showing top 20 rows
```

### 3. Top 20 most used locations and count of spoken lines (using `GROUP BY`)

```python
spark.sql("""
    SELECT raw_location_text, COUNT(*) AS line_count
    FROM lines_table
    WHERE speaking_line = 'true'
    GROUP BY raw_location_text
    ORDER BY line_count DESC
""").show(20, False)
```

**Output:**

```text
+-------------------------------+----------+
|raw_location_text              |line_count|
+-------------------------------+----------+
|Simpson Home                   |29668     |
|Springfield Elementary School  |5874      |
|Moe's Tavern                   |3937      |
|Springfield Nuclear Power Plant|2989      |
|Kwik-E-Mart                    |1234      |
|Simpson Living Room            |1148      |
|First Church of Springfield    |1132      |
|Springfield Street             |1024      |
|Simpson Car                    |982       |
|Springfield                    |981       |
|Flanders Home                  |970       |
|Springfield Town Hall          |922       |
|Springfield Retirement Castle  |876       |
|Street                         |857       |
|Burns Manor                    |827       |
|Courtroom                      |700       |
|Springfield Mall               |685       |
|Simpson Kitchen                |677       |
|Bart's Treehouse               |642       |
|Bart's Bedroom                 |606       |
+-------------------------------+----------+
only showing top 20 rows
```

### 4. Seasons with the highest average IMDb rating (descending)

```python
spark.sql("""
    SELECT
        season,
        COUNT(*) AS episode_count,
        AVG(try_cast(imdb_rating AS DOUBLE)) AS avg_imdb_rating
    FROM episodes_table
    GROUP BY season
    ORDER BY avg_imdb_rating DESC
""").show(50, False)
```

**Output:**

```text
+------+-------------+------------------+
|season|episode_count|avg_imdb_rating   |
+------+-------------+------------------+
|5     |22           |8.336363636363636 |
|7     |25           |8.324             |
|6     |25           |8.312             |
|4     |22           |8.268181818181818 |
|8     |25           |8.219999999999999 |
|3     |24           |8.154166666666665 |
|2     |22           |8.04090909090909  |
|9     |25           |7.8439999999999985|
|1     |13           |7.807692307692307 |
|10    |23           |7.569565217391306 |
|12    |21           |7.361904761904761 |
|11    |22           |7.290909090909093 |
|13    |22           |7.140909090909091 |
|14    |22           |7.077272727272727 |
|15    |22           |7.045454545454546 |
|16    |21           |7.042857142857143 |
|18    |22           |7.0               |
|19    |20           |6.935             |
|20    |21           |6.895238095238096 |
|17    |22           |6.863636363636362 |
|25    |22           |6.831818181818181 |
|21    |23           |6.821739130434783 |
|23    |22           |6.813636363636365 |
|22    |22           |6.804545454545456 |
|27    |22           |6.786363636363635 |
|24    |22           |6.777272727272727 |
|26    |22           |6.704545454545454 |
|28    |4            |6.6               |
+------+-------------+------------------+
```

---

## Section 2: Additional Question

**Question:** Which 10 characters have the most spoken lines in the series, and how many total words did each speak?

```python
df_characters = spark.read.format("csv").options(header="true").load(f"{base_path}/simpsons_characters.csv")
df_characters.createOrReplaceTempView("characters_table")

spark.sql("""
    SELECT
        c.name AS character_name,
        COUNT(*) AS spoken_lines,
        SUM(try_cast(l.word_count AS INT)) AS total_words
    FROM lines_table l
    JOIN characters_table c ON l.character_id = c.id
    WHERE l.speaking_line = 'true'
    GROUP BY c.id, c.name
    ORDER BY spoken_lines DESC
""").show(10, False)
```

**Output:**

```text
+-------------------+------------+-----------+
|character_name     |spoken_lines|total_words|
+-------------------+------------+-----------+
|Homer Simpson      |27777       |265340     |
|Marge Simpson      |13138       |122361     |
|Bart Simpson       |13068       |108315     |
|Lisa Simpson       |10733       |97330      |
|C. Montgomery Burns|3068        |35425      |
|Moe Szyslak        |2759        |31560      |
|Seymour Skinner    |2342        |26911      |
|Ned Flanders       |2025        |22237      |
|Grampa Simpson     |1856        |19522      |
|Milhouse Van Houten|1783        |14713      |
+-------------------+------------+-----------+
only showing top 10 rows
```
