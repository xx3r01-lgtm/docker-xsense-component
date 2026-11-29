from app.publisher import alarm_bool, scalars, slug

def test_scalars_nested():
    assert dict(scalars({"battery": {"level": 80}, "online": True})) == {
        "battery.level": 80, "online": True
    }

def test_alarm_values():
    assert alarm_bool("alarmStatus", "1") is True
    assert alarm_bool("smokeAlarm", "cleared") is False
    assert alarm_bool("temperature", 22) is None

def test_slug():
    assert slug("Kitchen Smoke Alarm #1") == "kitchen_smoke_alarm_1"
