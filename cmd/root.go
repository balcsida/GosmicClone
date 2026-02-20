package cmd

import (
	"fmt"

	"github.com/GosmicClone/gosmicclone/internal/logger"
	"github.com/spf13/cobra"
)

var (
	cfgFile      string
	scrubFile    string
	logFile      string
	version      = "dev"
)

var rootCmd = &cobra.Command{
	Use:   "gosmicclone",
	Short: "Clone Azure Cosmos DB collections with optional data anonymization",
	Long: `GosmicClone is a CLI tool for cloning Azure Cosmos DB collections.
It supports full collection migration including documents, stored procedures,
UDFs, triggers, and optional data scrubbing/anonymization.`,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		return logger.Init(logFile)
	},
}

var versionCmd = &cobra.Command{
	Use:   "version",
	Short: "Print the version number",
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Println("gosmicclone", version)
	},
}

func init() {
	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "config.yaml", "config file path")
	rootCmd.PersistentFlags().StringVar(&scrubFile, "scrub-rules", "", "scrub rules file path")
	rootCmd.PersistentFlags().StringVar(&logFile, "log-file", "", "log output file path")

	rootCmd.AddCommand(versionCmd)
}

func Execute() error {
	return rootCmd.Execute()
}
