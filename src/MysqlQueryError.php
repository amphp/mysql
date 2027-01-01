<?php declare(strict_types=1);

namespace Amp\Mysql;

use Amp\Sql\SqlQueryError;

final class MysqlQueryError extends SqlQueryError
{
    public function __construct(
        string $message,
        int $code,
        private readonly ?string $sqlState,
        string $query,
        ?\Throwable $previous = null,
    ) {
        parent::__construct($message, $query, $previous);
        $this->code = $code;
    }

    /**
     * Returns the five-character SQLSTATE, or null if the server did not provide one.
     */
    public function getSqlState(): ?string
    {
        return $this->sqlState;
    }
}
