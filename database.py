from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker
from dotenv import load_dotenv
import os

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

engine = create_engine(DATABASE_URL,
                       connect_args={
                           "options": "-c timezone=UTC"
                       })

SessionLocal = sessionmaker (
    autocommit = False,
    autoflush=False,
    bind=engine
)

base = declarative_base()

def init_db():
    import models

    base.metadata.create_all(bind=engine)