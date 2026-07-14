<?php

declare(strict_types=1);

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create($this->tableName(), function (Blueprint $table): void {
            $table->id();
            $table->string('event_id', 64)->index();
            $table->string('trace_id', 64)->index();
            $table->string('topic')->index();
            $table->string('partition_key');
            $table->json('payload');
            $table->string('status', 16)->index();
            $table->text('error')->nullable();
            $table->unsignedBigInteger('school_id')->nullable()->index();
            $table->timestamp('occurred_at');
            $table->timestamp('created_at')->nullable();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists($this->tableName());
    }

    private function tableName(): string
    {
        return (string) config('notifier.logging.table', 'notification_logs');
    }
};
