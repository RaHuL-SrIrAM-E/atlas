"""Application entry point. No routes are defined in Milestone 0."""

from fastapi import FastAPI


def create_app() -> FastAPI:
    return FastAPI(title="Atlas", version="0.1.0")


app = create_app()
