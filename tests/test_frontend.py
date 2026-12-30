import os

import pytest


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
def test_dashboard_chat():
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_file("frontend/app.py", default_timeout=45).run()
    assert not app.exception
    assert app.success and len(app.metric) >= 5
    assert app.dataframe[0].value.shape[0] == 6
    app.button[0].click().run()
    assert not app.exception
    app.radio[0].set_value("Assistant").run()
    app.chat_input[0].set_value("What's the status?").run()
    assert not app.exception
    assert "LLM_API_KEY" in app.chat_message[-1].text[0].value
