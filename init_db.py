from app.database import engine, Base
from app.config import settings
import sqlalchemy
from sqlalchemy import text

print("=" * 60)
print("数据库初始化脚本")
print("=" * 60)

try:
    print(f"\n正在连接MySQL: {settings.MYSQL_HOST}:{settings.MYSQL_PORT}")
    temp_engine = sqlalchemy.create_engine(
        f"mysql+pymysql://{settings.MYSQL_USER}:{settings.MYSQL_PASSWORD}@{settings.MYSQL_HOST}:{settings.MYSQL_PORT}",
        isolation_level="AUTOCOMMIT"
    )

    with temp_engine.connect() as conn:
        conn.execute(text(f"CREATE DATABASE IF NOT EXISTS {settings.MYSQL_DATABASE} CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"))
        print(f"✓ 数据库 '{settings.MYSQL_DATABASE}' 已创建/存在")

    print("\n正在创建数据表...")
    Base.metadata.create_all(bind=engine)
    print("✓ 所有数据表创建成功")

    print("\n" + "=" * 60)
    print("数据库初始化完成!")
    print("=" * 60)

except Exception as e:
    print(f"\n❌ 错误: {e}")
    print("\n请检查:")
    print("1. MySQL服务是否已启动")
    print("2. 配置文件 .env 中的数据库连接信息是否正确")
    print("3. MySQL用户是否有创建数据库的权限")
