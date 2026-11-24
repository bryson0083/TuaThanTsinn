"""籌碼面共用計算工具。

提供 400 張大戶相關欄位的計算邏輯，供 ANA001 各選股 notebook 共用。
本模組為純計算：資料由呼叫端（notebook）以 FinLab 讀取後傳入，不做任何外部 I/O。
"""
import numpy as np
import pandas as pd


def calc_streak(df):
    """依資料列計算各欄位（股票）從最新一期往回的連增／連減期數，回傳 Int64 Series"""
    sign = np.sign(df.diff().round(2))  # +1 / -1 / 0 / NaN；round(2) 消除浮點誤差
    last = sign.iloc[-1]
    match = sign.eq(last, axis=1)
    count = match.iloc[::-1].cumprod().sum()
    return (count * last).astype('Int64')


def build_400_holder_columns(inv_400, inv_400_ratio):
    """組裝 400 張大戶三個籌碼欄位。

    參數：
        inv_400: FinLab `etl:inventory:大於四百張人數` 寬表
        inv_400_ratio: FinLab `etl:inventory:大於四百張佔比` 寬表

    回傳 DataFrame，欄位依序為：
        symbol | 400張大戶連增期數 | 大於四百張佔比 | 大於四百張佔比連增期數
    """
    last_streak = calc_streak(inv_400).rename('400張大戶連增期數').rename_axis('symbol').reset_index()
    last_ratio = inv_400_ratio.iloc[-1].round(2).rename('大於四百張佔比').rename_axis('symbol').reset_index()
    last_ratio_streak = calc_streak(inv_400_ratio).rename('大於四百張佔比連增期數').rename_axis('symbol').reset_index()

    result = last_streak.merge(last_ratio, on='symbol', how='outer')
    result = result.merge(last_ratio_streak, on='symbol', how='outer')
    return pd.DataFrame(result)
