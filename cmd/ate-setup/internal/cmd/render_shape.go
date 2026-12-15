package cmd

import "github.com/spf13/cobra"

var renderSystemShapeCmd = &cobra.Command{
	Use:         "render-system-shape <image-lock>",
	Short:       "Render the control-plane bundle and egress without a cluster or registry",
	Annotations: map[string]string{clusterAnnotation: "no"},
	Args:        cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return env.RenderSystemShape(cmd.Context(), args[0], cmd.OutOrStdout())
	},
}
